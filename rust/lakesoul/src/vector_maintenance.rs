// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! Vector maintenance role for the packaged `lakesoul` executable.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use lakesoul_datafusion::MetaDataClient;
use lakesoul_datafusion::vector_maintenance::vector_maintenance_stats;
use lakesoul_datafusion::vector_worker::{
    AutoCompactionOverrides, AutoCompactionProfile, CONSOLIDATION_RUNS_PER_PUBLICATION,
    VectorWorkerConfig, resolve_auto_compaction_config, run_vector_maintenance_once,
    run_vector_maintenance_worker,
};
use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceRequest, VectorMicrobatchPolicy,
};

/// Previous default for `--max-segments-per-cluster`. Kept as the base value so
/// a missing profile and missing advanced flag resolve to the old behaviour.
const DEFAULT_MAX_SEGMENTS_PER_CLUSTER: usize = 8;

#[derive(Debug, Parser)]
#[command(
    about = "Run durable balanced-vector maintenance from the primary metadata queue"
)]
struct Args {
    /// Automatic-compaction profile: `online` (50 ms poll, catch-up only,
    /// consolidation deferred) or `maintenance` (20 ms poll, bounded + watermark
    /// consolidation, catch-up forced on).
    ///
    /// Omit it to keep the explicit per-flag configuration; pass an advanced
    /// flag to override a single preset value.
    #[arg(long, value_enum, value_name = "online|maintenance")]
    profile: Option<AutoCompactionProfile>,
    /// Reconcile and process one bounded claim batch, then exit.
    #[arg(long)]
    once: bool,
    /// Durable lease owner. Defaults to a unique process identity.
    #[arg(long)]
    owner: Option<String>,
    /// Restrict reconciliation and claims to one metadata table ID.
    #[arg(long)]
    table_id: Option<String>,
    /// Print the read-only vector maintenance watermark view and exit.
    #[arg(long)]
    stats: bool,
    /// Include current-shard physical watermarks (<=4096 shards) in --stats.
    /// Requires --table-id; 0 (default) reports queue watermarks only.
    #[arg(long, requires = "stats", default_value_t = 0)]
    stats_shard_limit: usize,
    /// Enqueue one bounded consolidation request for every partition of
    /// --table-id and exit. This is a vector-side trigger; native writes and
    /// the native commit path are not involved.
    #[arg(long, requires = "table_id")]
    trigger_consolidation: bool,
    /// Explicitly sweep bounded pages of expired VECTOR INDEX objects. Runs
    /// only with --apply-vector-gc and never from the periodic worker.
    #[arg(long, requires_all = ["table_id", "apply_vector_gc", "gc_cursor_file"], conflicts_with_all = ["once", "stats", "trigger_consolidation"])]
    gc_vector_index_pages: bool,
    /// Required second confirmation for physical vector-object deletion.
    #[arg(long, requires = "gc_vector_index_pages")]
    apply_vector_gc: bool,
    /// Resume the explicit bounded vector GC sweep for this table.
    #[arg(long, requires = "gc_vector_index_pages")]
    gc_cursor_file: Option<PathBuf>,
    /// Maximum object-list pages per invocation (1..=100).
    #[arg(long, requires = "gc_vector_index_pages", default_value_t = 1, value_parser = clap::value_parser!(u16).range(1..=100))]
    gc_pages: u16,
    /// Maximum shard prefixes visited per invocation (1..=16).
    #[arg(long, requires = "gc_vector_index_pages", default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=16))]
    gc_page_shards: u8,
    /// Maximum object entries scanned per shard page (1..=4096).
    #[arg(long, requires = "gc_vector_index_pages", default_value_t = 256, value_parser = clap::value_parser!(u16).range(1..=4096))]
    gc_page_objects: u16,
    // ----------------------------------------------------------------------
    // Advanced per-knob overrides. Hidden from the default --help: the
    // supported interface is --profile=online|maintenance, and these stay for
    // A/B runs and rollback. Omitted => the profile preset (or the previous
    // default when no profile is given).
    //
    // The per-claim consolidation budget knobs (max_shards=8, max_runs=4,
    // max_attempts_per_shard=2, max_segments=4096, max_metadata_bytes=4 MiB,
    // max_duration=20 s) were never CLI flags; they remain the
    // `VectorConsolidationBudget::default()` constants so a profile cannot widen
    // the admission budget.
    // ----------------------------------------------------------------------
    #[arg(long, hide = true, default_value_t = 1)]
    claim_limit: usize,
    #[arg(long, hide = true, default_value_t = 120)]
    lease_seconds: u64,
    #[arg(long, hide = true, default_value_t = 5)]
    poll_seconds: u64,
    /// Advanced: optional sub-second poll interval (20..=3600000 ms); overrides
    /// --poll-seconds and the profile cadence when set.
    #[arg(long, hide = true, value_parser = clap::value_parser!(u64).range(20..=3_600_000))]
    poll_millis: Option<u64>,
    /// Advanced: per-cluster delta-run target; overrides the profile preset.
    #[arg(long, hide = true)]
    max_segments_per_cluster: Option<usize>,
    /// Advanced: force bounded vector consolidation on or off
    /// (`--bounded-consolidation=false` disables it under a profile).
    #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    bounded_consolidation: Option<bool>,
    /// Advanced: force real-watermark consolidation on or off; needs bounded
    /// consolidation (the maintenance profile preset enables it).
    #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    watermark_consolidation: Option<bool>,
    #[arg(long, hide = true)]
    microbatch: bool,
    /// Estimate only proved local append files for one vector partition at a time.
    #[arg(long, hide = true, requires = "microbatch")]
    microbatch_bounded_suffix: bool,
    /// Minimum pending input rows; omit to disable the row threshold.
    #[arg(long, hide = true, requires = "microbatch", value_parser = clap::value_parser!(u64).range(1..))]
    microbatch_min_rows: Option<u64>,
    /// Minimum pending stored file bytes; omit to disable the byte threshold.
    #[arg(long, hide = true, requires = "microbatch", value_parser = clap::value_parser!(u64).range(1..))]
    microbatch_min_bytes: Option<u64>,
    /// Maximum eligibility wait in milliseconds; defaults to 1000 when enabled.
    #[arg(long, hide = true, requires = "microbatch", value_parser = clap::value_parser!(u64).range(1..=60_000))]
    microbatch_max_wait_ms: Option<u64>,
    /// Advanced: drive automatic expired-vector-object reclamation from this
    /// worker (requires a table scope and claim_limit=1).
    #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true", conflicts_with = "once")]
    vector_gc_auto: Option<bool>,
    /// Advanced: short poll delay after a productive claim leaves
    /// consolidation-only debt.
    #[arg(long, hide = true, conflicts_with = "once", value_parser = clap::value_parser!(u64).range(100..=1000))]
    ready_consolidation_poll_ms: Option<u64>,
    /// JSON object of native object-store options. Contents are never logged.
    #[arg(long, value_name = "FILE")]
    object_store_options: Option<PathBuf>,
}

impl Args {
    fn microbatch_policy(&self) -> Option<VectorMicrobatchPolicy> {
        self.microbatch.then(|| VectorMicrobatchPolicy {
            min_rows: self.microbatch_min_rows,
            min_bytes: self.microbatch_min_bytes,
            max_wait: Duration::from_millis(self.microbatch_max_wait_ms.unwrap_or(1000)),
        })
    }

    /// Advanced settings the operator actually passed; `None` keeps the profile
    /// preset (or the base configuration when no profile is given).
    fn advanced_overrides(&self) -> AutoCompactionOverrides {
        AutoCompactionOverrides {
            poll_interval_millis: self.poll_millis,
            bounded_consolidation: self.bounded_consolidation,
            watermark_consolidation: self.watermark_consolidation,
            max_segments_per_cluster: self.max_segments_per_cluster,
            vector_gc_auto: self.vector_gc_auto,
        }
    }

    /// Configuration carrying the CLI defaults for every setting no profile
    /// owns. The two collapsed knobs are fixed here instead of being flags.
    fn base_config(&self) -> VectorWorkerConfig {
        VectorWorkerConfig {
            table_id: self.table_id.clone(),
            claim_limit: self.claim_limit,
            lease_ttl: Duration::from_secs(self.lease_seconds),
            poll_interval_seconds: self.poll_seconds,
            poll_interval_millis: None,
            max_segments_per_cluster: DEFAULT_MAX_SEGMENTS_PER_CLUSTER,
            bounded_consolidation: false,
            // Collapsed from the CLI: 2 -> 4 cut the maintenance window from
            // 78.7 s to 52.1 s, while 8 and 16 changed the publication count by
            // zero. The measurement picks the value, not the operator.
            consolidation_runs_per_publication: CONSOLIDATION_RUNS_PER_PUBLICATION,
            // Collapsed from the CLI: sharing one row/byte budget across runs
            // never shipped as a default and stays off.
            aggregate_run_budget: false,
            microbatch: self.microbatch_policy(),
            microbatch_bounded_suffix: self.microbatch_bounded_suffix,
            watermark_consolidation: false,
            ready_consolidation_poll: self
                .ready_consolidation_poll_ms
                .map(Duration::from_millis),
            vector_gc_auto: false,
        }
    }

    fn resolve_config(&self) -> Result<VectorWorkerConfig, rootcause::Report> {
        resolve_auto_compaction_config(
            self.profile,
            self.advanced_overrides(),
            self.base_config(),
        )
    }
}

/// Parse and run vector maintenance with the packaged command name.
pub(crate) fn run_with_args<I, T>(
    bin_name: &str,
    args: I,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args = Args::parse_from(
        std::iter::once(OsString::from(bin_name)).chain(args.into_iter().map(Into::into)),
    );
    let outcome = run(args);
    dump_object_store_accounting();
    outcome.map_err(|error| format!("vector maintenance failed: {error}").into())
}

/// Prints the object-store request/byte totals when the accounting switch is
/// on. Consolidation rewrite amplification is measured from this line: the
/// worker runs as its own process, so the probe cannot snapshot its counters.
fn dump_object_store_accounting() {
    if !lakesoul_io::object_store_metrics::vector_io_accounting_enabled() {
        return;
    }
    let snapshot = lakesoul_io::object_store_metrics::vector_io_snapshot();
    println!(
        "VECTOR_IO_ACCOUNT {}",
        serde_json::json!({
            "gets": snapshot.gets, "heads": snapshot.heads,
            "ranges": snapshot.ranges, "lists": snapshot.lists,
            "puts": snapshot.puts, "deletes": snapshot.deletes,
            "get_bytes": snapshot.get_bytes, "put_bytes": snapshot.put_bytes,
            "segment_gets": snapshot.segment_gets,
            "segment_bytes": snapshot.segment_bytes,
            "data_gets": snapshot.data_gets, "data_bytes": snapshot.data_bytes,
            "other_gets": snapshot.other_gets, "other_bytes": snapshot.other_bytes,
        })
    );
}

fn run(args: Args) -> Result<(), rootcause::Report> {
    let config = args.resolve_config()?;
    install_profile_environment(args.profile);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|error| {
            rootcause::report!("failed to start the tokio runtime: {error}")
        })?;
    runtime.block_on(run_async(args, config))
}

/// Export a profile's catch-up switches before the process spawns any thread.
///
/// The catch-up, publication and consolidation readers call `std::env::var`
/// lazily from worker threads, so the values must be installed while the process
/// is still single-threaded; plumbing them through the layers below would change
/// `lakesoul-metadata` and `lakesoul-vector` signatures for a configuration
/// detail. `std::env::set_var` is unsafe in edition 2024 because a concurrent
/// reader would be unsound, hence the single `unsafe` block.
fn install_profile_environment(profile: Option<AutoCompactionProfile>) {
    let Some(profile) = profile else {
        // No profile: keep the ambient variables and the previous env-driven
        // behaviour untouched.
        return;
    };
    // SAFETY: `run` is still single-threaded here. The Tokio runtime is built
    // only after this call, so no worker thread exists yet and no other thread
    // can read or write the process environment concurrently.
    unsafe {
        for (name, value) in profile.catchup_environment() {
            std::env::set_var(name, value);
        }
    }
}

/// Fail before creating or updating the cursor when the metadata deletion
/// fence is missing or failed its trust checks.
fn require_gc_registry(ready: bool) -> Result<(), rootcause::Report> {
    if !ready {
        return Err(rootcause::report!(
            "status=deferred_registry_unready: vector GC registry/fence is missing or untrusted; \
             provision the metadata schema (script/metadata_migrate.py migrate) and verify \
             registry ownership, privileges, and triggers before retrying"
        ));
    }
    Ok(())
}

async fn run_async(
    args: Args,
    config: VectorWorkerConfig,
) -> Result<(), rootcause::Report> {
    let owner = args.owner.unwrap_or_else(|| {
        format!(
            "vector-worker-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        )
    });
    let options: HashMap<String, String> = if let Some(path) = args.object_store_options {
        serde_json::from_slice(&tokio::fs::read(path).await?)?
    } else {
        HashMap::new()
    };
    let client = Arc::new(MetaDataClient::from_env().await?);
    if args.stats {
        let stats = vector_maintenance_stats(
            &client,
            args.table_id.as_deref(),
            args.stats_shard_limit.min(4096),
        )
        .await?;
        println!("{}", serde_json::to_string_pretty(&stats)?);
        return Ok(());
    }
    if args.gc_vector_index_pages {
        if !args.apply_vector_gc {
            return Err(rootcause::report!(
                "explicit vector GC requires --apply-vector-gc"
            ));
        }
        let catalog = client.vector_index_catalog();
        require_gc_registry(catalog.vector_gc_registry_ready().await?)?;
        let table_id = args.table_id.as_deref().expect("clap requires --table-id");
        let cursor_path = args
            .gc_cursor_file
            .as_ref()
            .expect("clap requires --gc-cursor-file");
        let mut cursor = if tokio::fs::try_exists(cursor_path).await? {
            serde_json::from_slice::<lakesoul_datafusion::vector_gc::VectorGcCursor>(
                &tokio::fs::read(cursor_path).await?,
            )?
        } else {
            lakesoul_datafusion::vector_gc::VectorGcCursor::default()
        };
        if cursor
            .table_id
            .as_deref()
            .is_some_and(|existing| existing != table_id)
        {
            return Err(rootcause::report!(
                "vector GC cursor belongs to a different table"
            ));
        }
        cursor.table_id = Some(table_id.to_owned());
        let mut total = lakesoul_datafusion::vector_gc::VectorGcPageReport {
            cursor: cursor.clone(),
            ..Default::default()
        };
        for _ in 0..usize::from(args.gc_pages) {
            let page = lakesoul_datafusion::vector_gc::sweep_vector_index_pages(
                Arc::clone(&client),
                &options,
                &mut cursor,
                1,
                usize::from(args.gc_page_shards),
                usize::from(args.gc_page_objects),
            )
            .await?;
            if page.shards_deferred > 0 {
                // Distinguish an unavailable metadata fence from normal
                // deferrals, such as an active reader or contention.
                require_gc_registry(catalog.vector_gc_registry_ready().await?)?;
            }
            total.pages_scanned += page.pages_scanned;
            total.shards_scanned += page.shards_scanned;
            total.shards_deferred += page.shards_deferred;
            total.objects_scanned += page.objects_scanned;
            total.objects_deleted =
                total.objects_deleted.saturating_add(page.objects_deleted);
            total.bytes_deleted = total.bytes_deleted.saturating_add(page.bytes_deleted);
            total.effective_grace_seconds = total
                .effective_grace_seconds
                .max(page.effective_grace_seconds);
            total.complete = page.complete;
            cursor = page.cursor;
            // Write then rename: a crash cannot leave a truncated cursor which
            // could be mistaken for a completed physical sweep.
            let cursor_tmp = cursor_path
                .with_extension(format!("{}.tmp", uuid::Uuid::new_v4().simple()));
            tokio::fs::write(&cursor_tmp, serde_json::to_vec_pretty(&cursor)?).await?;
            tokio::fs::rename(&cursor_tmp, cursor_path).await?;
            if page.complete {
                break;
            }
        }
        total.cursor = cursor;
        println!("{}", serde_json::to_string_pretty(&total)?);
        return Ok(());
    }
    if args.trigger_consolidation {
        let table_id = args.table_id.as_deref().expect("clap requires --table-id");
        let info = client
            .get_table_info_by_table_id(table_id)
            .await?
            .ok_or_else(|| rootcause::report!("table '{table_id}' not found"))?;
        let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
        if properties
            .get("vector_index_columns")
            .is_none_or(|value| value.is_null())
        {
            return Err(rootcause::report!("table '{table_id}' has no vector index"));
        }
        let epoch = match properties.get("vector_index_epoch") {
            None => 0i64,
            Some(serde_json::Value::String(value)) => value
                .parse()
                .map_err(|_| rootcause::report!("invalid vector_index_epoch"))?,
            Some(value) => value
                .as_i64()
                .ok_or_else(|| rootcause::report!("invalid vector_index_epoch"))?,
        };
        if epoch < 0 {
            return Err(rootcause::report!("negative vector_index_epoch"));
        }
        let partitions = client.get_all_partition_info(table_id).await?;
        let mut enqueued = 0usize;
        for partition in &partitions {
            client
                .enqueue_maintenance(&MaintenanceRequest::new(
                    table_id,
                    &partition.partition_desc,
                    partition.version,
                    epoch,
                    MaintenanceActions::CONSOLIDATE,
                    i32::MAX,
                )?)
                .await?;
            enqueued += 1;
        }
        println!("{}", serde_json::json!({ "enqueued": enqueued }));
        return Ok(());
    }
    if args.once {
        let report =
            run_vector_maintenance_once(client, &owner, options, &config).await?;
        println!("{report:?}");
    } else {
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let signal = tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = stop.send(true);
        });
        let result = run_vector_maintenance_worker(
            client,
            &owner,
            options,
            config,
            Some(shutdown),
        )
        .await;
        signal.abort();
        let _ = signal.await;
        println!("{:?}", result?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn vector_gc_is_explicit_bounded_and_requires_apply_and_cursor() {
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--gc-vector-index-pages"
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--gc-vector-index-pages",
                "--table-id",
                "table_a",
                "--gc-cursor-file",
                "/tmp/gc.json"
            ])
            .is_err(),
            "physical deletion requires a separate apply confirmation"
        );
        let parsed = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--gc-vector-index-pages",
            "--apply-vector-gc",
            "--table-id",
            "table_a",
            "--gc-cursor-file",
            "/tmp/gc.json",
            "--gc-page-objects",
            "128",
            "--gc-pages",
            "2",
        ])
        .unwrap();
        assert!(parsed.gc_vector_index_pages);
        assert!(parsed.apply_vector_gc);
        assert_eq!(parsed.gc_pages, 2);
        assert_eq!(parsed.gc_page_shards, 1);
        assert_eq!(parsed.gc_page_objects, 128);
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--gc-vector-index-pages",
                "--apply-vector-gc",
                "--table-id",
                "table_a",
                "--gc-cursor-file",
                "/tmp/gc.json",
                "--gc-page-objects",
                "4097"
            ])
            .is_err()
        );
    }

    #[test]
    fn vector_gc_has_an_explicit_error_for_an_unready_registry() {
        let error = require_gc_registry(false).unwrap_err().to_string();
        assert!(
            error.contains("status=deferred_registry_unready"),
            "{error}"
        );
        assert!(error.contains("metadata_migrate.py migrate"), "{error}");
        assert!(require_gc_registry(true).is_ok());
    }

    #[test]
    fn stats_and_trigger_consolidation_are_explicit_modes() {
        let default = Args::try_parse_from(["lakesoul vector_maintenance"]).unwrap();
        assert!(!default.stats);
        assert!(!default.trigger_consolidation);
        let stats =
            Args::try_parse_from(["lakesoul vector_maintenance", "--stats"]).unwrap();
        assert!(stats.stats);
        assert_eq!(stats.table_id, None);
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--trigger-consolidation",
                "--table-id",
                "table_a",
            ])
            .unwrap()
            .trigger_consolidation
        );
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--trigger-consolidation"
            ])
            .is_err(),
            "manual consolidation trigger requires a table id"
        );
        assert_eq!(default.stats_shard_limit, 0);
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--stats-shard-limit",
                "8"
            ])
            .is_err(),
            "shard statistics require --stats"
        );
        assert_eq!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--stats",
                "--table-id",
                "table_a",
                "--stats-shard-limit",
                "8",
            ])
            .unwrap()
            .stats_shard_limit,
            8
        );
        // The CLI clamps the requested shard limit to 4096 before querying.
    }

    #[test]
    fn profile_parsing_accepts_the_two_profiles_and_rejects_unknown_values() {
        assert_eq!(
            Args::try_parse_from(["lakesoul vector_maintenance", "--profile=online"])
                .unwrap()
                .profile,
            Some(AutoCompactionProfile::Online)
        );
        assert_eq!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--profile",
                "maintenance"
            ])
            .unwrap()
            .profile,
            Some(AutoCompactionProfile::Maintenance)
        );
        assert_eq!(
            Args::try_parse_from(["lakesoul vector_maintenance"])
                .unwrap()
                .profile,
            None,
            "no profile means no preset"
        );
        let error =
            Args::try_parse_from(["lakesoul vector_maintenance", "--profile=offline"])
                .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::InvalidValue);
    }

    #[test]
    fn profile_expansion_applies_to_the_resolved_worker_config() {
        let online =
            Args::try_parse_from(["lakesoul vector_maintenance", "--profile=online"])
                .unwrap()
                .resolve_config()
                .unwrap();
        assert_eq!(online.poll_interval(), Duration::from_millis(50));
        assert!(!online.bounded_consolidation);
        assert!(!online.watermark_consolidation);
        assert_eq!(online.max_segments_per_cluster, 8);
        assert!(!online.vector_gc_auto);

        let maintenance = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--profile=maintenance",
        ])
        .unwrap()
        .resolve_config()
        .unwrap();
        assert_eq!(maintenance.poll_interval(), Duration::from_millis(20));
        assert!(maintenance.bounded_consolidation);
        assert!(maintenance.watermark_consolidation);
        assert_eq!(maintenance.max_segments_per_cluster, 2);
        assert!(!maintenance.vector_gc_auto);
    }

    #[test]
    fn explicit_advanced_flags_override_the_cli_profile() {
        let config = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--profile=online",
            "--poll-millis",
            "200",
            "--max-segments-per-cluster",
            "4",
            "--bounded-consolidation",
        ])
        .unwrap()
        .resolve_config()
        .unwrap();
        assert_eq!(config.poll_interval(), Duration::from_millis(200));
        assert_eq!(config.max_segments_per_cluster, 4);
        assert!(config.bounded_consolidation);
        // Settings without an explicit override keep the profile value.
        assert!(!config.watermark_consolidation);

        // The optional-value form can turn a preset-on switch off.
        let disabled = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--profile=maintenance",
            "--bounded-consolidation=false",
            "--watermark-consolidation=false",
        ])
        .unwrap()
        .resolve_config()
        .unwrap();
        assert!(!disabled.bounded_consolidation);
        assert!(!disabled.watermark_consolidation);
        assert_eq!(disabled.poll_interval(), Duration::from_millis(20));

        // The GC switch is preset off and can be turned on explicitly.
        let gc = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--profile=online",
            "--table-id",
            "table_a",
            "--vector-gc-auto",
        ])
        .unwrap()
        .resolve_config()
        .unwrap();
        assert!(gc.vector_gc_auto);
    }

    #[test]
    fn omitted_profile_keeps_the_previous_cli_defaults() {
        let parsed = Args::try_parse_from(["lakesoul vector_maintenance"]).unwrap();
        let config = parsed.resolve_config().unwrap();
        assert_eq!(config.table_id, None);
        assert_eq!(config.claim_limit, 1);
        assert_eq!(config.lease_ttl, Duration::from_secs(120));
        assert_eq!(config.poll_interval_seconds, 5);
        assert_eq!(config.poll_interval(), Duration::from_secs(5));
        assert_eq!(config.poll_interval_millis, None);
        assert_eq!(config.max_segments_per_cluster, 8);
        assert!(!config.bounded_consolidation);
        assert!(!config.watermark_consolidation);
        assert!(!config.vector_gc_auto);
        assert!(config.microbatch.is_none());
        assert!(!config.microbatch_bounded_suffix);
        assert_eq!(config.ready_consolidation_poll, None);
        // The two collapsed knobs are fixed in code and no longer flags.
        assert_eq!(
            config.consolidation_runs_per_publication,
            CONSOLIDATION_RUNS_PER_PUBLICATION
        );
        assert_eq!(config.consolidation_runs_per_publication, 4);
        assert!(!config.aggregate_run_budget);
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--consolidation-runs-per-publication",
                "2"
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--aggregate-run-budget"
            ])
            .is_err()
        );
    }

    #[test]
    fn help_exposes_the_profile_surface_and_hides_advanced_knobs() {
        let help = Args::command().render_help().to_string();
        assert!(help.contains("--profile <online|maintenance>"), "{help}");
        for advanced in [
            "--bounded-consolidation",
            "--watermark-consolidation",
            "--poll-millis",
            "--max-segments-per-cluster",
            "--vector-gc-auto",
            "--ready-consolidation-poll-ms",
            "--microbatch",
        ] {
            assert!(
                !help.contains(advanced),
                "{advanced} must stay hidden from the default help: {help}"
            );
        }
    }

    #[test]
    fn bounded_suffix_requires_microbatch_opt_in() {
        let flag = "--microbatch-bounded-suffix";
        assert!(
            !Args::try_parse_from(["lakesoul vector_maintenance"])
                .unwrap()
                .microbatch_bounded_suffix
        );
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--bounded-consolidation",
                flag
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--bounded-consolidation",
                "--microbatch",
                flag,
            ])
            .unwrap()
            .microbatch_bounded_suffix
        );
    }

    #[test]
    fn ready_consolidation_poll_is_scoped_to_the_daemon() {
        let default = Args::try_parse_from(["lakesoul vector_maintenance"]).unwrap();
        assert_eq!(default.ready_consolidation_poll_ms, None);
        let unscoped = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--ready-consolidation-poll-ms",
            "250",
        ])
        .unwrap();
        assert!(
            unscoped.resolve_config().is_err(),
            "ready polling needs bounded consolidation and a table scope"
        );
        let mut args = vec![
            "lakesoul vector_maintenance",
            "--bounded-consolidation",
            "--table-id",
            "table_a",
            "--ready-consolidation-poll-ms",
            "250",
        ];
        assert_eq!(
            Args::try_parse_from(args.clone())
                .unwrap()
                .resolve_config()
                .unwrap()
                .ready_consolidation_poll,
            Some(Duration::from_millis(250))
        );
        args.push("--once");
        assert!(Args::try_parse_from(args).is_err());
    }

    #[test]
    fn microbatch_is_explicit_and_allows_time_only_or_threshold_policies() {
        let default = Args::try_parse_from(["lakesoul vector_maintenance"]).unwrap();
        assert!(default.microbatch_policy().is_none());
        assert_eq!(default.bounded_consolidation, None);
        let time_only = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--bounded-consolidation",
            "--microbatch",
        ])
        .unwrap()
        .microbatch_policy()
        .unwrap();
        assert_eq!(time_only.min_rows, None);
        assert_eq!(time_only.min_bytes, None);
        assert_eq!(time_only.max_wait, Duration::from_millis(1000));
        let thresholds = Args::try_parse_from([
            "lakesoul vector_maintenance",
            "--bounded-consolidation",
            "--microbatch",
            "--microbatch-min-rows",
            "256",
            "--microbatch-min-bytes",
            "4096",
            "--microbatch-max-wait-ms",
            "60000",
        ])
        .unwrap()
        .microbatch_policy()
        .unwrap();
        assert_eq!(thresholds.min_rows, Some(256));
        assert_eq!(thresholds.min_bytes, Some(4096));
        assert_eq!(thresholds.max_wait, Duration::from_secs(60));
    }

    #[test]
    fn microbatch_rejects_unenabled_options_and_invalid_limits() {
        assert!(
            Args::try_parse_from(["lakesoul vector_maintenance", "--microbatch"])
                .unwrap()
                .resolve_config()
                .is_err(),
            "microbatch needs bounded consolidation"
        );
        // A profile can satisfy that prerequisite without repeating the flag.
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--profile=maintenance",
                "--microbatch"
            ])
            .unwrap()
            .resolve_config()
            .is_ok()
        );
        for option in [
            "--microbatch-min-rows",
            "--microbatch-min-bytes",
            "--microbatch-max-wait-ms",
        ] {
            assert!(
                Args::try_parse_from(["lakesoul vector_maintenance", option, "1"])
                    .is_err()
            );
            assert!(
                Args::try_parse_from([
                    "lakesoul vector_maintenance",
                    "--bounded-consolidation",
                    "--microbatch",
                    option,
                    "0",
                ])
                .is_err()
            );
        }
        assert!(
            Args::try_parse_from([
                "lakesoul vector_maintenance",
                "--bounded-consolidation",
                "--microbatch",
                "--microbatch-max-wait-ms",
                "60001",
            ])
            .is_err()
        );
    }
}
