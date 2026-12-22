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

//! The memory a long-lived span holds must not grow with the events logged in
//! it, whether or not a collector is there to receive them.

use core::alloc::{GlobalAlloc, Layout};
use core::sync::atomic::{AtomicI64, Ordering};
use std::alloc::System;
use std::process::{Command, Stdio};

use nativelink_macro::nativelink_test;
use nativelink_util::background_spawn;
use nativelink_util::telemetry::init_tracing;

/// Counts the bytes that are allocated and not yet freed.
#[derive(Debug)]
struct CountingAllocator;

static LIVE_BYTES: AtomicI64 = AtomicI64::new(0);

fn signed(size: usize) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

// SAFETY: Every call is passed on to the system allocator unchanged.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE_BYTES.fetch_add(signed(layout.size()), Ordering::Relaxed);
        // SAFETY: Same contract as the caller's.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(signed(layout.size()), Ordering::Relaxed);
        // SAFETY: Same contract as the caller's.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

const CHILD_VARIABLE: &str = "NATIVELINK_TEST_LONG_SPAN_CHILD";
/// Enough to fill every bounded buffer between a log call and an exporter.
const WARM_UP_EVENTS: u64 = 20_000;
const EVENTS: u64 = 200_000;
/// What the bounded buffers may differ by between two readings. An event
/// that is kept takes more than 100 bytes, so keeping them all takes more
/// than 20 MB.
const ALLOWED_GROWTH_BYTES: i64 = 8 * 1024 * 1024;

async fn log_events(count: u64) {
    for index in 0..count {
        tracing::info!(index, "Still running");
        if index % 100 == 0 {
            tokio::task::yield_now().await;
        }
    }
}

/// Runs in a process of its own, since [`init_tracing`] sets up the whole
/// process and prints to its standard output.
#[expect(
    clippy::disallowed_methods,
    reason = "the child measures the runtime and tracing of a real process"
)]
#[tokio::main]
async fn child() {
    init_tracing().await.expect("tracing starts");
    let growth = background_spawn!("long_lived_task", async {
        log_events(WARM_UP_EVENTS).await;
        let before = LIVE_BYTES.load(Ordering::Relaxed);
        log_events(EVENTS).await;
        LIVE_BYTES.load(Ordering::Relaxed) - before
    })
    .await
    .expect("the task finishes");
    eprintln!("live bytes grew by {growth} over {EVENTS} events");
    std::process::exit(i32::from(growth >= ALLOWED_GROWTH_BYTES));
}

#[nativelink_test]
async fn events_in_a_long_lived_span_are_not_kept() {
    let output = Command::new(std::env::current_exe().expect("own path"))
        .args([
            "--exact",
            "long_lived_span_child",
            "--ignored",
            "--nocapture",
        ])
        .env(CHILD_VARIABLE, "1")
        .env("RUST_LOG", "info")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("the child starts");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("live bytes grew by"),
        "the child did not measure anything: {stderr}"
    );
    assert!(output.status.success(), "{stderr}");
}

#[test]
#[ignore = "started by events_in_a_long_lived_span_are_not_kept"]
fn long_lived_span_child() {
    if std::env::var_os(CHILD_VARIABLE).is_some() {
        child();
    }
}
