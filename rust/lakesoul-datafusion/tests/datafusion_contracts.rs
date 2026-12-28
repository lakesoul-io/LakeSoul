// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Single integration-test binary for `lakesoul-datafusion`.
//!
//! Each suite used to be its own non-cacheable test executable. Declaring
//! them as modules links once and keeps the shared dependency build small.

#[path = "datafusion_contracts/discovery_tests.rs"]
mod discovery_tests;

#[path = "datafusion_contracts/pg_plan.rs"]
mod pg_plan;

#[path = "datafusion_contracts/session_config_env.rs"]
mod session_config_env;

#[path = "datafusion_contracts/vector_bounded_consolidation.rs"]
mod vector_bounded_consolidation;

#[path = "datafusion_contracts/vector_consolidation_batch.rs"]
mod vector_consolidation_batch;

#[path = "datafusion_contracts/vector_gc.rs"]
mod vector_gc;

#[path = "datafusion_contracts/vector_maintenance.rs"]
mod vector_maintenance;

#[path = "datafusion_contracts/vector_microbatch.rs"]
mod vector_microbatch;

#[path = "datafusion_contracts/vector_pending_tail.rs"]
mod vector_pending_tail;

#[path = "datafusion_contracts/vector_reader_reuse.rs"]
mod vector_reader_reuse;

#[path = "datafusion_contracts/vector_worker.rs"]
mod vector_worker;

#[cfg(feature = "ivm")]
#[path = "datafusion_contracts/worker_admission.rs"]
mod worker_admission;

/// Run a single test with fresh process-wide configuration and caches.
fn run_isolated_test(test: &str, command_env: impl FnOnce(&mut std::process::Command)) {
    let executable = std::env::current_exe().expect("current contract test executable");
    let mut command = std::process::Command::new(executable);
    command_env(&mut command);
    let output = command
        .args(["--exact", test, "--test-threads=1", "--nocapture"])
        .output()
        .expect("run isolated contract test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "isolated contract test {test} exited with {}\nstdout:\n{stdout}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
    );
}
