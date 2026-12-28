// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::distributed::{
    LakeSoulWorkerOptions, WorkerAdmissionConfig, lakesoul_worker,
};
use lakesoul_datafusion::session::ExecutionMemoryArgs;
use lakesoul_ivm::IvmRuntimeConfig;

#[tokio::test]
async fn rejected_admission_preserves_installed_ivm_config() {
    const CHILD: &str = "LAKESOUL_TEST_IVM_ADMISSION_CHILD";
    if std::env::var_os(CHILD).is_none() {
        super::run_isolated_test(
            "worker_admission::rejected_admission_preserves_installed_ivm_config",
            |command| {
                command.env(CHILD, "1");
            },
        );
        return;
    }

    // Only the installed configuration owns this runtime. A weak reference
    // lets us detect replacement without keeping the old runtime alive.
    let config = IvmRuntimeConfig::default();
    let original = Arc::downgrade(&config.runtime);
    lakesoul_ivm::config::install(config);

    let mut options = LakeSoulWorkerOptions {
        core_args: CoreArgs::default(),
        memory_pool: ExecutionMemoryArgs::default().create_pool(),
        memory_monitor: None,
        admission: WorkerAdmissionConfig {
            soft_max_active_tasks: 2,
            hard_max_active_tasks: 1,
            ..Default::default()
        },
        status_heartbeat_interval: Duration::from_secs(1),
    };
    let Err(error) = lakesoul_worker(&options) else {
        panic!("worker accepted soft=2, hard=1");
    };
    assert!(error.to_string().contains("hard task limit"), "{error}");
    assert!(
        original.upgrade().is_some(),
        "rejected worker replaced IVM config"
    );

    options.admission.hard_max_active_tasks = 2;
    let _worker = lakesoul_worker(&options).unwrap();
    assert!(
        original.upgrade().is_none(),
        "valid worker did not install its config"
    );
}
