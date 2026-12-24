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

//! `OTEL_SDK_DISABLED=true` stops every OTLP export and leaves the local log
//! as it is.

use core::time::Duration;
use std::io::{BufRead, BufReader, Read};
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Instant;

use nativelink_util::background_spawn;
use nativelink_util::telemetry::init_tracing;

const CHILD_VARIABLE: &str = "NATIVELINK_TEST_TELEMETRY_CHILD";
const EVENTS: usize = 5_000;
const LOAD_DONE: &str = "the load is done";
/// Many times the export intervals that the child runs with.
const QUIET_TIME: Duration = Duration::from_secs(2);
const LATE_CONNECTION: Duration = Duration::from_millis(200);
const LIMIT: Duration = Duration::from_secs(60);

/// Logs from the start on, puts load on all three signals, and ends when its
/// standard input does. Runs in a process of its own, since [`init_tracing`]
/// sets up the whole process and prints to its standard output.
#[expect(
    clippy::disallowed_methods,
    reason = "the child runs the tracing of a real process, from start to end"
)]
#[tokio::main]
async fn child() {
    init_tracing().await.expect("tracing starts");
    background_spawn!("load", async {
        for index in 0..EVENTS {
            tracing::info_span!("request", index).in_scope(|| {
                tracing::info!(monotonic_counter.requests = 1, "event of the load");
                tracing::debug!("hidden event");
            });
            if index % 100 == 0 {
                tokio::task::yield_now().await;
            }
        }
        tracing::info!("{LOAD_DONE}");
    })
    .await
    .expect("the load finishes");
    tokio::task::spawn_blocking(|| std::io::stdin().read_to_end(&mut Vec::new()))
        .await
        .expect("the wait finishes")
        .expect("standard input can be read");
}

#[test]
#[ignore = "started by the tests of this file"]
fn telemetry_child() {
    if std::env::var_os(CHILD_VARIABLE).is_some() {
        child();
    }
}

/// How many connections a collector sees until the child has ended, and how
/// often the child printed each of its events.
struct Outcome {
    connections: usize,
    events: usize,
    hidden_events: usize,
}

#[expect(
    clippy::disallowed_methods,
    reason = "the parent has no runtime, and two plain threads read for it"
)]
fn run_child(disabled: Option<&str>, expect_export: bool) -> Outcome {
    let collector = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let port = collector.local_addr().expect("an address").port();
    let (connected, connections) = mpsc::channel();
    // It keeps every connection and never answers.
    std::thread::spawn(move || {
        while let Ok((stream, _)) = collector.accept() {
            if connected.send(stream).is_err() {
                break;
            }
        }
    });

    let mut command = Command::new(std::env::current_exe().expect("own path"));
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy().into_owned();
        if name.starts_with("OTEL_") || name.starts_with("NL_") {
            command.env_remove(name);
        }
    }
    if let Some(value) = disabled {
        command.env("OTEL_SDK_DISABLED", value);
    }
    let mut child = command
        .args(["--exact", "telemetry_child", "--ignored", "--nocapture"])
        .env(CHILD_VARIABLE, "1")
        .env("RUST_LOG", "info")
        .env("NL_LOG", "compact")
        .env(
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            format!("http://127.0.0.1:{port}"),
        )
        .env("OTEL_BLRP_SCHEDULE_DELAY", "50")
        .env("OTEL_BSP_SCHEDULE_DELAY", "50")
        .env("OTEL_METRIC_EXPORT_INTERVAL", "50")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("the child starts");

    let stdout = child.stdout.take().expect("standard output");
    let (printed, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if printed.send(line.expect("a line of text")).is_err() {
                break;
            }
        }
    });

    let mut output = Vec::new();
    while !output
        .last()
        .is_some_and(|line: &String| line.contains(LOAD_DONE))
    {
        output.push(lines.recv_timeout(LIMIT).expect("the load finishes"));
    }

    let mut streams = Vec::new();
    let deadline = Instant::now() + if expect_export { LIMIT } else { QUIET_TIME };
    // Logs, traces and metrics have a connection each.
    while streams.len() < 3 {
        let left = deadline.saturating_duration_since(Instant::now());
        let Ok(stream) = connections.recv_timeout(left) else {
            break;
        };
        streams.push(stream);
    }
    // Without a collector that answers, a last export would wait for its time
    // limit, so let go of the connections first.
    let seen = streams.len();
    drop(streams);
    drop(child.stdin.take());
    assert!(child.wait().expect("the child ends").success());
    output.extend(lines.iter());

    let count = |text: &str| output.iter().filter(|line| line.contains(text)).count();
    // One made just before the end can still be on its way to this thread.
    let late = core::iter::from_fn(|| connections.recv_timeout(LATE_CONNECTION).ok()).count();
    Outcome {
        connections: seen + late,
        events: count("event of the load"),
        hidden_events: count("hidden event"),
    }
}

#[test]
fn all_three_signals_are_exported_unless_disabled() {
    // The specification knows no other value than "true" that disables it.
    for value in [None, Some(""), Some("false"), Some("1")] {
        let outcome = run_child(value, true);
        assert!(
            outcome.connections >= 3,
            "{value:?}: {} connection(s), expected one of each signal",
            outcome.connections
        );
        assert_eq!((outcome.events, outcome.hidden_events), (EVENTS, 0));
    }
}

#[test]
fn a_disabled_sdk_exports_nothing_and_logs_as_before() {
    for value in ["true", "TRUE"] {
        let outcome = run_child(Some(value), false);
        assert_eq!(outcome.connections, 0, "{value}: something was exported");
        assert_eq!((outcome.events, outcome.hidden_events), (EVENTS, 0));
    }
}
