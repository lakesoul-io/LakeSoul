// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Deferred secondary-index maintenance.
//!
//! Writes only commit data.  Text and vector catch-up are owned by the unified
//! `lakesoul index_maintenance` command, which keeps both index kinds and the
//! vector maintenance queue in one process.  For the default `local` executor
//! the gateway supervises that command as a child process instead of running a
//! second, text-only background loop; deployments that already manage the
//! unified runner themselves use `external`, and `off` disables it.  Searches
//! keep read-your-writes visibility by scanning pending data files (see
//! `search.rs`).

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use tokio::process::{Child, Command};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::config::{IndexDefaults, IndexMaintenanceExecutor, LakesoulConfig};

/// Environment override for [`IndexDefaults::index_maintenance_executor`].
const EXECUTOR_ENV: &str = "LAKESOUL_ES_INDEX_MAINTENANCE_EXECUTOR";
/// Environment override for [`IndexDefaults::index_maintenance_bin`].
const BINARY_ENV: &str = "LAKESOUL_INDEX_MAINTENANCE_BIN";

/// A supervised `lakesoul index_maintenance` child.
pub struct MaintenanceSupervisor {
    shutdown: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

impl MaintenanceSupervisor {
    /// Stop the child and wait for the supervisor task.  The child gets
    /// SIGTERM first so it can release leases; a stuck build is killed after
    /// a short grace period.
    pub async fn stop(self) {
        let _ = self.shutdown.send(true);
        let _ = self.handle.await;
    }
}

/// Resolve the executor, honoring the deployment environment override.
pub fn executor(defaults: &IndexDefaults) -> IndexMaintenanceExecutor {
    match std::env::var(EXECUTOR_ENV) {
        Ok(value) if !value.trim().is_empty() => {
            match value.trim().to_ascii_lowercase().as_str() {
                "local" => IndexMaintenanceExecutor::Local,
                "external" => IndexMaintenanceExecutor::External,
                "off" => IndexMaintenanceExecutor::Off,
                other => {
                    tracing::warn!(
                        value = other,
                        "invalid {EXECUTOR_ENV}; using the configured executor"
                    );
                    defaults.index_maintenance_executor
                }
            }
        }
        _ => defaults.index_maintenance_executor,
    }
}

/// Resolve the `lakesoul` binary used by the local executor.
pub fn resolve_program(defaults: &IndexDefaults) -> PathBuf {
    if let Some(program) = &defaults.index_maintenance_bin {
        return program.clone();
    }
    if let Ok(value) = std::env::var(BINARY_ENV)
        && !value.trim().is_empty()
    {
        return PathBuf::from(value);
    }
    if let Ok(current) = std::env::current_exe() {
        for directory in [current.parent(), current.parent().and_then(Path::parent)]
            .into_iter()
            .flatten()
        {
            let candidate = directory.join("lakesoul");
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    PathBuf::from("lakesoul")
}

/// Object-store settings forwarded to the unified maintenance child.
///
/// The gateway's own session uses the `[lakesoul]` config for its warehouse
/// and S3 credentials, while `lakesoul index_maintenance` reads the same
/// settings from `LAKESOUL_WAREHOUSE` / `AWS_*`.  Passing the configured
/// values explicitly keeps a config-only deployment (no `AWS_*` in the
/// gateway process environment) consistent instead of letting the child fall
/// back to the local filesystem or a different bucket.  Unset config fields
/// stay inherited from the environment.
fn lakesoul_child_env(lakesoul: &LakesoulConfig) -> Vec<(&'static str, String)> {
    let mut values = Vec::new();
    let mut push = |key: &'static str, value: &Option<String>| {
        if let Some(value) = value.as_deref().filter(|value| !value.is_empty()) {
            values.push((key, value.to_string()));
        }
    };
    push("LAKESOUL_WAREHOUSE", &lakesoul.warehouse_prefix);
    push("AWS_ENDPOINT", &lakesoul.endpoint);
    push("AWS_BUCKET", &lakesoul.s3_bucket);
    push("AWS_ACCESS_KEY_ID", &lakesoul.s3_access_key);
    push("AWS_SECRET_ACCESS_KEY", &lakesoul.s3_secret_key);
    // Always pin the addressing style: a false config value must override an
    // inherited `AWS_S3_VIRTUAL_HOST_STYLE=true` from the gateway environment.
    values.push((
        "AWS_S3_VIRTUAL_HOST_STYLE",
        lakesoul.s3_virtual_host_style.to_string(),
    ));
    values
}

fn apply_lakesoul_child_env(command: &mut Command, lakesoul: &LakesoulConfig) {
    command.envs(lakesoul_child_env(lakesoul));
}

/// Start the configured maintenance executor.
///
/// Returns a supervisor for `local`, or `None` for `external`/`off`.
pub fn spawn(
    defaults: &IndexDefaults,
    lakesoul: &LakesoulConfig,
) -> Option<MaintenanceSupervisor> {
    match executor(defaults) {
        IndexMaintenanceExecutor::Local => {
            let program = resolve_program(defaults);
            tracing::info!(
                program = %program.display(),
                "starting the unified index maintenance child"
            );
            Some(spawn_supervisor(program, lakesoul.clone()))
        }
        IndexMaintenanceExecutor::External => {
            tracing::info!(
                "external index maintenance configured; run `lakesoul index_maintenance` \
                 to drive deferred text and vector catch-up"
            );
            None
        }
        IndexMaintenanceExecutor::Off => {
            tracing::info!("background index maintenance is disabled");
            None
        }
    }
}

fn spawn_supervisor(program: PathBuf, lakesoul: LakesoulConfig) -> MaintenanceSupervisor {
    let (shutdown, mut shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        loop {
            let mut command = Command::new(&program);
            command
                .arg("index_maintenance")
                .stdin(Stdio::null())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());
            apply_lakesoul_child_env(&mut command, &lakesoul);
            install_parent_death_signal(&mut command);

            let started = Instant::now();
            let mut child = match command.spawn() {
                Ok(child) => child,
                Err(error) => {
                    tracing::warn!(
                        %error,
                        program = %program.display(),
                        "spawning the index maintenance child failed"
                    );
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = shutdown_rx.changed() => break,
                    }
                    continue;
                }
            };

            tokio::select! {
                status = child.wait() => {
                    match status {
                        Ok(status) => tracing::warn!(%status, "index maintenance child exited"),
                        Err(error) => tracing::warn!(
                            %error,
                            "waiting for index maintenance child failed"
                        ),
                    }
                    if started.elapsed() >= Duration::from_secs(60) {
                        backoff = Duration::from_secs(1);
                    } else {
                        backoff = (backoff * 2).min(Duration::from_secs(60));
                    }
                }
                _ = shutdown_rx.changed() => {
                    terminate_child(&mut child).await;
                    break;
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = shutdown_rx.changed() => break,
            }
        }
    });
    MaintenanceSupervisor { shutdown, handle }
}

async fn terminate_child(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: `kill` is async-signal-safe and only sends a signal.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
    }
    match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
    }
}

#[cfg(target_os = "linux")]
fn install_parent_death_signal(command: &mut Command) {
    // SAFETY: the closure only calls `prctl`, which is async-signal-safe and
    // does not touch the allocator. It runs after fork and before exec.
    unsafe {
        command.pre_exec(|| {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(not(target_os = "linux"))]
fn install_parent_death_signal(_command: &mut Command) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::IndexDefaults;

    #[test]
    fn configured_binary_wins_over_sibling_discovery() {
        let defaults = IndexDefaults {
            index_maintenance_bin: Some(PathBuf::from("/opt/lakesoul/bin/lakesoul")),
            ..IndexDefaults::default()
        };
        assert_eq!(
            resolve_program(&defaults),
            PathBuf::from("/opt/lakesoul/bin/lakesoul")
        );
    }

    #[test]
    fn off_and_external_do_not_spawn() {
        for executor in [
            IndexMaintenanceExecutor::Off,
            IndexMaintenanceExecutor::External,
        ] {
            let defaults = IndexDefaults {
                index_maintenance_executor: executor,
                ..IndexDefaults::default()
            };
            assert!(spawn(&defaults, &LakesoulConfig::default()).is_none());
        }
    }

    #[test]
    fn configured_object_store_env_reaches_the_child() {
        let lakesoul = LakesoulConfig {
            warehouse_prefix: Some("s3://bucket/prefix".to_string()),
            endpoint: Some("http://127.0.0.1:9000".to_string()),
            s3_bucket: Some("bucket".to_string()),
            s3_access_key: Some("key".to_string()),
            s3_secret_key: Some("secret".to_string()),
            s3_virtual_host_style: false,
            ..LakesoulConfig::default()
        };
        let env = lakesoul_child_env(&lakesoul);
        let get = |key: &str| {
            env.iter()
                .find(|(candidate, _)| *candidate == key)
                .map(|(_, value)| value.as_str())
        };
        assert_eq!(get("LAKESOUL_WAREHOUSE"), Some("s3://bucket/prefix"));
        assert_eq!(get("AWS_ENDPOINT"), Some("http://127.0.0.1:9000"));
        assert_eq!(get("AWS_BUCKET"), Some("bucket"));
        assert_eq!(get("AWS_ACCESS_KEY_ID"), Some("key"));
        assert_eq!(get("AWS_SECRET_ACCESS_KEY"), Some("secret"));
        assert_eq!(get("AWS_S3_VIRTUAL_HOST_STYLE"), Some("false"));

        // Unset config fields stay inherited from the process environment.
        let env = lakesoul_child_env(&LakesoulConfig {
            s3_virtual_host_style: true,
            ..LakesoulConfig::default()
        });
        assert!(!env.iter().any(|(key, _)| *key == "AWS_BUCKET"));
        assert_eq!(
            env.iter()
                .find(|(key, _)| *key == "AWS_S3_VIRTUAL_HOST_STYLE")
                .map(|(_, value)| value.as_str()),
            Some("true")
        );
    }
}
