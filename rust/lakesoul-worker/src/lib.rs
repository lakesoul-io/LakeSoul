// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! LakeSoul distributed worker.
//!
//! The standalone entry point is `lakesoul worker`; `lakesoul-worker` was the
//! separate binary before the two executables were merged. Object-store flags
//! match the coordinator CLI (`CoreArgs`): the worker and the coordinator must
//! observe identical S3/HDFS/warehouse configuration so serialized stage plans
//! resolve their object stores.

use std::ffi::OsString;
use std::io::{ErrorKind, IsTerminal};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use clap::{CommandFactory, FromArgMatches, Parser};
use lakesoul_common::misc::JiffTime;
use lakesoul_datafusion::cli::{CoreArgs, IvmArgs};
use lakesoul_datafusion::distributed::{
    AdmissionStats, DISTRIBUTED_PROTOCOL_VERSION, LakeSoulWorkerOptions,
    MemoryMonitorConfig, MemoryStatusMonitor, Worker, WorkerAdmissionConfig,
    lakesoul_worker, serve_lakesoul_worker, set_ivm_worker_options,
};
use lakesoul_datafusion::session::{ExecutionMemoryArgs, parse_memory_limit};
use lakesoul_observability::{
    LogFormat, MemorySamplingArgs, PrometheusMetricsConfig, TracingConfig, allocator,
    init_tracing, install_prometheus_metrics, spawn_reload_on_sighup,
};
use metrics::{Counter, Gauge, counter, describe_counter, describe_gauge, gauge};
use tokio::sync::watch;
use tracing::info;

const ADMISSION_ACTIVE_TASKS: &str = "lakesoul_worker_admission_active_tasks";
const ADMISSION_QUEUED_TASKS: &str = "lakesoul_worker_admission_queued_tasks";
const ADMISSION_PEAK_ACTIVE_TASKS: &str = "lakesoul_worker_admission_peak_active_tasks";
const ADMISSION_REJECTED_TOTAL: &str = "lakesoul_worker_admission_rejected_total";
const ADMISSION_METRICS_INTERVAL: Duration = Duration::from_millis(500);

struct AdmissionMetrics {
    active_tasks: Gauge,
    queued_tasks: Gauge,
    peak_active_tasks: Gauge,
    rejected_total: Counter,
}

impl AdmissionMetrics {
    fn new() -> Self {
        describe_gauge!(
            ADMISSION_ACTIVE_TASKS,
            "Active task slots currently admitted by the worker"
        );
        describe_gauge!(
            ADMISSION_QUEUED_TASKS,
            "Task keys currently waiting in the worker admission queue"
        );
        describe_gauge!(
            ADMISSION_PEAK_ACTIVE_TASKS,
            "Highest number of simultaneously active task slots observed since worker start"
        );
        describe_counter!(
            ADMISSION_REJECTED_TOTAL,
            "Task admission requests rejected because the queue was full, the wait timed out, or the hard limit was reached"
        );
        let active_tasks = gauge!(ADMISSION_ACTIVE_TASKS);
        active_tasks.set(0.0);
        let queued_tasks = gauge!(ADMISSION_QUEUED_TASKS);
        queued_tasks.set(0.0);
        let peak_active_tasks = gauge!(ADMISSION_PEAK_ACTIVE_TASKS);
        peak_active_tasks.set(0.0);
        let rejected_total = counter!(ADMISSION_REJECTED_TOTAL);
        rejected_total.absolute(0);
        Self {
            active_tasks,
            queued_tasks,
            peak_active_tasks,
            rejected_total,
        }
    }

    fn update(&self, stats: AdmissionStats) {
        self.active_tasks.set(stats.active_tasks as f64);
        self.queued_tasks.set(stats.queued_tasks as f64);
        self.peak_active_tasks.set(stats.peak_active_tasks as f64);
        self.rejected_total.absolute(stats.rejected_total);
    }
}

fn spawn_admission_metrics(
    worker: Worker,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let metrics = AdmissionMetrics::new();
    if let Some(stats) = worker.admission_stats() {
        metrics.update(stats);
    }
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = tokio::time::sleep(ADMISSION_METRICS_INTERVAL) => {
                    if let Some(stats) = worker.admission_stats() {
                        metrics.update(stats);
                    }
                }
            }
        }
    })
}

#[derive(Parser, Debug)]
#[command(
    name = "lakesoul-worker",
    about = "LakeSoul distributed worker",
    version = lakesoul_build_info::VERSION_WITH_COMMIT,
)]
struct Args {
    /// Bind address.
    #[arg(long, env = "LAKESOUL_WORKER_BIND", default_value = "0.0.0.0")]
    bind: String,

    /// gRPC port this worker serves on.
    #[arg(long, env = "LAKESOUL_WORKER_PORT", default_value_t = 50051)]
    port: u16,

    /// Address serving Prometheus metrics.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_METRICS_ADDR",
        default_value = "127.0.0.1:19091"
    )]
    metrics_addr: SocketAddr,

    #[command(flatten)]
    core: CoreArgs,

    /// IVM refresh-engine options; pass the coordinator's values unchanged.
    #[command(flatten)]
    ivm_runtime: IvmArgs,

    #[command(flatten)]
    memory: ExecutionMemoryArgs,

    #[command(flatten)]
    memory_sampling: MemorySamplingArgs,

    /// Memory pressure threshold; any pool or RSS ratio at or above this enters Overloaded.
    #[arg(long, env = "LAKESOUL_WORKER_MEMORY_THRESHOLD", default_value_t = 0.85)]
    memory_threshold: f64,

    /// Cooldown in seconds before returning to Normal after ratios drop below the threshold.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_MEMORY_COOLDOWN_SECS",
        default_value_t = 30
    )]
    memory_cooldown_secs: u64,

    /// Pod memory limit override in bytes (K/M/G/Ki/Mi/Gi accepted); unset reads cgroup.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_POD_MEMORY_LIMIT",
        value_parser = parse_memory_limit
    )]
    pod_memory_limit: Option<usize>,

    /// WatchWorkerStatus heartbeat interval in milliseconds.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_STATUS_HEARTBEAT_MS",
        default_value_t = 1000,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    status_heartbeat_ms: u64,

    /// Active tasks soft threshold before younger queries wait and sampling defers.
    /// Zero disables the soft limit. Must be <= hard limit.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_SOFT_MAX_ACTIVE_TASKS",
        default_value_t = WorkerAdmissionConfig::default().soft_max_active_tasks
    )]
    soft_max_active_tasks: usize,

    /// Maximum active tasks across all queries on this worker. Must be greater
    /// than or equal to the soft limit. Set both to zero to disable task limits.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_HARD_MAX_ACTIVE_TASKS",
        default_value_t = WorkerAdmissionConfig::default().hard_max_active_tasks
    )]
    hard_max_active_tasks: usize,

    /// Number of distinct task keys allowed to wait. Zero rejects immediately.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_ADMISSION_QUEUE_SIZE",
        default_value_t = WorkerAdmissionConfig::default().queue_size
    )]
    admission_queue_size: usize,

    /// Maximum wait for one ExecuteTask request, in seconds.
    #[arg(
        long,
        env = "LAKESOUL_WORKER_ADMISSION_WAIT_TIMEOUT_SECS",
        default_value_t = WorkerAdmissionConfig::default()
            .admission_wait_timeout
            .as_secs(),
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    admission_wait_timeout_secs: u64,
}

impl Args {
    fn admission_config(&self) -> std::io::Result<WorkerAdmissionConfig> {
        let soft = self.soft_max_active_tasks;
        let hard = self.hard_max_active_tasks;
        if hard < soft {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "--hard-max-active-tasks ({hard}) must be at least \
                     --soft-max-active-tasks ({soft}). Set both to 0 to disable task limits."
                ),
            ));
        }
        Ok(WorkerAdmissionConfig {
            soft_max_active_tasks: soft,
            hard_max_active_tasks: hard,
            queue_size: self.admission_queue_size,
            admission_wait_timeout: Duration::from_secs(self.admission_wait_timeout_secs),
        })
    }
}

/// Parse and run the standalone `lakesoul-worker` command line.
pub fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_with_args("lakesoul-worker", std::env::args_os().skip(1))
}

/// Parse and run the worker command line under `bin_name`.
pub fn run_with_args<I, T>(
    bin_name: &str,
    args: I,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let argv =
        std::iter::once(OsString::from(bin_name)).chain(args.into_iter().map(Into::into));
    let matches = Args::command()
        .name(bin_name.to_string())
        .get_matches_from(argv);
    let args = Args::from_arg_matches(&matches).unwrap_or_else(|error| error.exit());
    run_args(args)
}

fn run_args(args: Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let admission = args.admission_config()?;
    let Args {
        bind,
        port,
        metrics_addr,
        core,
        ivm_runtime,
        memory,
        memory_sampling,
        memory_threshold,
        memory_cooldown_secs,
        pod_memory_limit,
        status_heartbeat_ms,
        ..
    } = args;
    if !(memory_threshold > 0.0 && memory_threshold <= 1.0) {
        return Err(std::io::Error::new(
            ErrorKind::InvalidInput,
            format!("worker memory threshold must be in (0, 1], got {memory_threshold}"),
        )
        .into());
    }

    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(core.worker_threads.max(2))
        .enable_all()
        .build()?
        .block_on(async move {
            // The OTLP/gRPC exporter builds its tonic channel here; that needs
            // an active Tokio reactor.
            let tracing_guard = Arc::new(init_tracing(
                TracingConfig::new("lakesoul-worker"),
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
                LogFormat::new()
                    .with_target(false)
                    .with_file(false)
                    // Tee'd into LAKESOUL_LOG_DIR for Loki: escape codes would
                    // end up in the log store, so color only a real terminal.
                    .with_ansi(std::io::stdout().is_terminal()),
                JiffTime::log_from_env(),
            )?);
            // Dynamic log level: edit LAKESOUL_LOG_FILTER_FILE and
            // `kill -HUP <pid>`.
            spawn_reload_on_sighup(tracing_guard.filter_handle());
            allocator::log_active();
            install_prometheus_metrics(PrometheusMetricsConfig::new(
                "lakesoul-worker",
                metrics_addr,
            ))?;
            if let Some(endpoint) = tracing_guard.otlp_endpoint() {
                info!(endpoint, "OTLP trace exporter enabled");
            }
            info!(
                version = lakesoul_build_info::VERSION,
                commit = lakesoul_build_info::GIT_COMMIT,
                target = lakesoul_build_info::TARGET,
                profile = lakesoul_build_info::PROFILE,
                metrics_addr = %metrics_addr,
                "starting LakeSoul worker (protocol {DISTRIBUTED_PROTOCOL_VERSION}) on {bind}:{port}"
            );

            // Created after the metrics recorder: the pool and the sampler
            // bind their gauges to it.
            memory.install_vortex_decode_budget()?;
            let memory_pool = memory.create_pool();
            let memory_monitor = MemoryStatusMonitor::new(
                Arc::clone(&memory_pool),
                memory.memory_limit as u64,
                Duration::from_millis(memory_sampling.memory_sample_interval_ms),
                MemoryMonitorConfig {
                    threshold: memory_threshold,
                    cooldown: Duration::from_secs(memory_cooldown_secs),
                    pod_memory_limit_bytes: pod_memory_limit
                        .filter(|bytes| *bytes > 0)
                        .map(|bytes| bytes as u64),
                },
            );
            memory_monitor.start()?;
            info!(
                pool_limit_bytes = memory.memory_limit,
                pod_limit_bytes = ?memory_monitor.pod_limit_bytes(),
                threshold = memory_threshold,
                cooldown_secs = memory_cooldown_secs,
                "worker memory monitor started"
            );
            {
                let pool = Arc::clone(&memory_pool);
                memory_sampling.spawn(allocator::stats_reader(), move || pool.reserved())?;
            }
            // A worker has no catalog session, so it registers the ADBC pools
            // that serialized federation plans resolve by server key.
            if std::env::var_os("LAKESOUL_PG_URL").is_some() {
                let meta = Arc::new(
                    lakesoul_datafusion::MetaDataClient::from_env()
                        .await
                        .map_err(|error| {
                            std::io::Error::other(error.to_string())
                        })?,
                );
                lakesoul_datafusion::federation::load_pools_from_metadata(&meta)
                    .await
                    .map_err(|error| {
                        std::io::Error::other(error.to_string())
                    })?;
                info!("federation ADBC pools registered");
            }
            let ivm_options = ivm_runtime.options();
            info!(
                view_parallelism = ivm_options.view_parallelism,
                max_active_tasks = ?ivm_options.max_active_tasks,
                max_derived_steps = ivm_options.max_derived_steps,
                state_index = ?ivm_options.state_index,
                internal_file_format = ivm_options.internal_file_format.name(),
                "IVM refresh options"
            );
            set_ivm_worker_options(ivm_options);
            info!(
                soft_max_active_tasks = admission.soft_max_active_tasks,
                hard_max_active_tasks = admission.hard_max_active_tasks,
                admission_queue_size = admission.queue_size,
                admission_wait_timeout_secs = admission.admission_wait_timeout.as_secs(),
                "worker admission configured"
            );
            let options = LakeSoulWorkerOptions {
                core_args: core,
                memory_pool,
                memory_monitor: Some(memory_monitor),
                admission,
                status_heartbeat_interval: Duration::from_millis(status_heartbeat_ms),
            };
            let addr: SocketAddr = format!("{bind}:{port}").parse()?;
            let listener = tokio::net::TcpListener::bind(addr).await?;
            let worker = lakesoul_worker(&options)?;
            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            let metrics_task = spawn_admission_metrics(worker.clone(), shutdown_rx);
            let result = serve_lakesoul_worker(worker, listener).await;
            let _ = shutdown_tx.send(true);
            let _ = metrics_task.await;
            result?;
            Ok(())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_config(argv: &[&str], soft: usize, hard: usize, queue: usize, secs: u64) {
        let config = Args::try_parse_from(argv)
            .unwrap()
            .admission_config()
            .unwrap();
        assert_eq!(config.soft_max_active_tasks, soft);
        assert_eq!(config.hard_max_active_tasks, hard);
        assert_eq!(config.queue_size, queue);
        assert_eq!(config.admission_wait_timeout, Duration::from_secs(secs));
    }

    #[test]
    fn admission_maps_disabled_limits_and_one_second_timeout() {
        assert_config(
            &[
                "worker",
                "--soft-max-active-tasks",
                "0",
                "--hard-max-active-tasks",
                "0",
                "--admission-queue-size",
                "0",
                "--admission-wait-timeout-secs",
                "1",
            ],
            0,
            0,
            0,
            1,
        );
    }

    #[test]
    fn admission_rejects_inconsistent_limits_before_startup() {
        for (flags, soft, hard) in [
            (
                vec!["--soft-max-active-tasks=2", "--hard-max-active-tasks=1"],
                2,
                1,
            ),
            (vec!["--hard-max-active-tasks=0"], 32, 0),
        ] {
            // Ignore any soft limit inherited from the test runner.
            let matches = Args::command()
                .mut_arg("soft_max_active_tasks", |arg| arg.env(None::<&str>))
                .try_get_matches_from(std::iter::once("worker").chain(flags))
                .unwrap();
            let args = Args::from_arg_matches(&matches).unwrap();
            let error = run_args(args)
                .unwrap_err()
                .downcast::<std::io::Error>()
                .expect("invalid task limits must fail before worker startup");
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
            let message = error.to_string();
            assert!(
                message.contains(&format!("--soft-max-active-tasks ({soft})")),
                "{message}"
            );
            assert!(
                message.contains(&format!("--hard-max-active-tasks ({hard})")),
                "{message}"
            );
        }
    }

    #[test]
    fn admission_cli_overrides_environment_and_defaults() {
        // Set real clap environment variables only in a child process so
        // parallel tests never see temporary values or mutate shared state.
        const CHILD: &str = "LAKESOUL_TEST_ADMISSION_CHILD";
        if std::env::var_os(CHILD).is_some() {
            assert_config(&["worker"], 3, 7, 11, 13);
            assert_config(
                &[
                    "worker",
                    "--soft-max-active-tasks=4",
                    "--hard-max-active-tasks=8",
                    "--admission-queue-size=12",
                    "--admission-wait-timeout-secs=14",
                ],
                4,
                8,
                12,
                14,
            );
            println!("checked worker admission precedence");
            return;
        }

        let defaults = Args::command()
            .mut_args(|arg| arg.env(None::<&str>))
            .try_get_matches_from(["worker"])
            .unwrap();
        let config = Args::from_arg_matches(&defaults)
            .unwrap()
            .admission_config()
            .unwrap();
        assert_eq!(config.soft_max_active_tasks, 32);
        assert_eq!(config.hard_max_active_tasks, 64);
        assert_eq!(config.queue_size, 256);
        assert_eq!(config.admission_wait_timeout, Duration::from_secs(60));

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::admission_cli_overrides_environment_and_defaults",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("LAKESOUL_WORKER_SOFT_MAX_ACTIVE_TASKS", "3")
            .env("LAKESOUL_WORKER_HARD_MAX_ACTIVE_TASKS", "7")
            .env("LAKESOUL_WORKER_ADMISSION_QUEUE_SIZE", "11")
            .env("LAKESOUL_WORKER_ADMISSION_WAIT_TIMEOUT_SECS", "13")
            .output()
            .unwrap();
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout)
                    .contains("checked worker admission precedence"),
            "{output:?}"
        );
    }

    #[test]
    fn admission_rejects_invalid_numbers() {
        for arg in [
            "--soft-max-active-tasks=-1",
            "--hard-max-active-tasks=-1",
            "--admission-queue-size=-1",
            "--admission-wait-timeout-secs=0",
            "--admission-wait-timeout-secs=1.5",
        ] {
            let error = Args::try_parse_from(["worker", arg]).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{arg}"
            );
        }
    }

    #[test]
    fn admission_metrics_export_active_queued_rejected_and_peak() {
        let recorder =
            metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let metrics = AdmissionMetrics::new();
            metrics.update(AdmissionStats {
                active_tasks: 5,
                queued_tasks: 3,
                peak_active_tasks: 8,
                rejected_total: 2,
            });
            let rendered = handle.render();
            assert!(
                rendered.contains("lakesoul_worker_admission_active_tasks 5"),
                "{rendered}"
            );
            assert!(
                rendered.contains("lakesoul_worker_admission_queued_tasks 3"),
                "{rendered}"
            );
            assert!(
                rendered.contains("lakesoul_worker_admission_peak_active_tasks 8"),
                "{rendered}"
            );
            assert!(
                rendered.contains("lakesoul_worker_admission_rejected_total 2"),
                "{rendered}"
            );

            metrics.update(AdmissionStats {
                active_tasks: 1,
                queued_tasks: 0,
                peak_active_tasks: 8,
                rejected_total: 5,
            });
            let rendered = handle.render();
            assert!(
                rendered.contains("lakesoul_worker_admission_active_tasks 1"),
                "{rendered}"
            );
            assert!(
                rendered.contains("lakesoul_worker_admission_queued_tasks 0"),
                "{rendered}"
            );
            assert!(
                rendered.contains("lakesoul_worker_admission_rejected_total 5"),
                "{rendered}"
            );
        });
    }
}
