// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! While no worker has room, actions that arrive must not each cost a pass
//! over the whole queue.

use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use nativelink_config::schedulers::SimpleSpec;
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_proto::com::github::trace_machina::nativelink::remote_execution::update_for_worker;
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::simple_scheduler::SimpleScheduler;
use nativelink_scheduler::worker::Worker;
use nativelink_scheduler::worker_scheduler::WorkerScheduler;
use nativelink_util::action_messages::{OperationId, WorkerId};
use nativelink_util::common::DigestInfo;
use nativelink_util::instant_wrapper::MockInstantWrapped;
use nativelink_util::operation_state_manager::ClientStateManager;
use nativelink_util::platform_properties::PlatformProperties;
use pretty_assertions::assert_eq;
use tokio::sync::{Notify, mpsc};
use utils::scheduler_utils::make_base_action_info;

#[allow(dead_code, reason = "shared with other tests")]
mod utils {
    pub(crate) mod scheduler_utils;
}

const NOW_TIME: u64 = 10_000;
const BURST: u8 = 100;

#[nativelink_test(start_paused = true)]
async fn burst_on_a_full_fleet_costs_few_passes() -> Result<(), Error> {
    let passes = Arc::new(AtomicU64::new(0));
    let task_change_notify = Arc::new(Notify::new());
    let counted_passes = Arc::clone(&passes);
    let (scheduler, _worker_scheduler) = SimpleScheduler::new_with_callback(
        &SimpleSpec::default(),
        memory_awaited_action_db_factory(0, &task_change_notify, MockInstantWrapped::default),
        move || {
            counted_passes.fetch_add(1, Ordering::Relaxed);
            async {}
        },
        task_change_notify,
        MockInstantWrapped::default,
        None,
    );
    let (tx, mut rx) = mpsc::channel(64);
    scheduler
        .add_worker(Worker::new(
            WorkerId("worker_id".to_string()),
            PlatformProperties::default(),
            tx,
            NOW_TIME,
            1, // One action fills the only worker.
        ))
        .await?;

    let mut listeners = Vec::new();
    let mut add = async |index: u8| -> Result<(), Error> {
        let mut action_info = make_base_action_info(
            UNIX_EPOCH + Duration::from_secs(NOW_TIME),
            DigestInfo::new([index; 32], 512),
        );
        Arc::make_mut(&mut action_info).platform_properties = HashMap::new();
        listeners.push(
            scheduler
                .add_action(OperationId::default(), action_info)
                .await?,
        );
        // The clock is paused, so this only lets the matching loop catch up.
        tokio::time::sleep(Duration::from_millis(1)).await;
        Ok(())
    };

    add(0).await?;
    let mut started = 0;
    while let Ok(update) = rx.try_recv() {
        if matches!(
            update.update,
            Some(update_for_worker::Update::StartAction(_))
        ) {
            started += 1;
        }
    }
    assert_eq!(started, 1, "the first action fills the worker");

    let before = passes.load(Ordering::Relaxed);
    for index in 1..=BURST {
        add(index).await?;
    }
    let burst_passes = passes.load(Ordering::Relaxed) - before;
    assert_eq!(listeners.len(), usize::from(BURST) + 1);
    // The burst takes 100 ms on the paused clock, less than the time the
    // scheduler waits between two passes that cannot place anything.
    assert!(
        burst_passes <= 1,
        "{BURST} actions that no worker had room for cost {burst_passes} passes"
    );
    Ok(())
}
