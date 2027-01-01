//
//  ░▀█▀░█▀▀░█▀█░█▀▄░█▀█░█▀▀░█░░░█▀▀
//  ░░█░░▀▀█░█░█░█▀▄░█▀█░█░░░█░░░█▀▀
//  ░░▀░░▀▀▀░▀▀▀░▀░▀░▀░▀░▀▀▀░▀▀▀░▀▀▀
//
//  tsoracle — Distributed Timestamp Oracle
//  https://www.tsoracle.rs
//
//  Copyright (c) 2026 PrismaRisk Inc.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]

//! tsoracle stress + chaos harness.

pub mod chaos;
pub mod config;
pub mod event;
pub mod git;
pub mod loadgen;
pub mod nemesis;
pub mod report;
pub mod sample;
pub mod schedule;
pub mod supervisor;
pub mod topology;
pub mod types;
pub mod violation;

/// MIRRORS `bench-minimal::parse_count` — kept in sync manually.
///
/// Accepts underscore digit separators and a single trailing lowercase
/// `k`/`m`/`g`: `1k` → 1_000, `2m` → 2_000_000, `1g` → 1_000_000_000.
pub fn parse_count(input: &str) -> Result<u64, String> {
    if input.is_empty() {
        return Err("empty input".into());
    }
    let (digits, multiplier) = match input.as_bytes().last().copied() {
        Some(b'k') => (&input[..input.len() - 1], 1_000u64),
        Some(b'm') => (&input[..input.len() - 1], 1_000_000u64),
        Some(b'g') => (&input[..input.len() - 1], 1_000_000_000u64),
        _ => (input, 1u64),
    };
    let cleaned: String = digits.chars().filter(|c| *c != '_').collect();
    if cleaned.is_empty() {
        return Err(format!("no digits in {input:?}"));
    }
    let base: u64 = cleaned
        .parse()
        .map_err(|e| format!("invalid number {input:?}: {e}"))?;
    base.checked_mul(multiplier)
        .ok_or_else(|| format!("overflow parsing {input:?}"))
}

use std::future::{Future, pending, ready};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use tokio::runtime::Builder;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::{ScenarioKind, StressConfig, TopologyKind};
use crate::event::SupervisorEvent;
use crate::git::GitInfo;
use crate::loadgen::{ClientTaskCfg, client_task};
use crate::nemesis::{play, random, scenario};
use crate::report::{
    ClientTaskError, HarnessErrorKind, LatencyStats, Outcome, RecordedCounts, Report, Throughput,
};
use crate::schedule::{RandomParams, Schedule};
use crate::supervisor::Supervisor;
use crate::topology::ChaosController;
use crate::topology::mem::MemTopology;
#[cfg(unix)]
use crate::topology::process::ProcessTopology;
use crate::topology::raft::RaftTopology;
use crate::types::ClientId;

/// Tuple returned by topology spawn helpers below: the chaos controller, the
/// endpoint strings clients should dial, and the join handle for the spawned
/// server task. Aliased to suppress `clippy::type_complexity`.
type SpawnedTopology = (
    Box<dyn ChaosController>,
    Vec<String>,
    tokio::task::JoinHandle<Result<(), tsoracle_server::ServerError>>,
);
type ClientHandle = (
    ClientId,
    JoinHandle<Result<u64, tsoracle_client::ClientError>>,
);

/// Histogram upper bound (60 seconds, microseconds).
pub(crate) const HISTO_MAX_US: u64 = 60_000_000;

/// Build a histogram with the standard bounds.
pub(crate) fn new_histogram() -> Histogram<u64> {
    // Bounds are compile-time constants; failure here would indicate a bug in
    // hdrhistogram itself. We use `unwrap_or_else` plus a fallback rather than
    // `.expect(..)` to stay within the crate's lint policy (warn on expect_used
    // in non-test code).
    Histogram::new_with_bounds(1, HISTO_MAX_US, 3).unwrap_or_else(|_| {
        // Fallback to a smaller, definitely-valid configuration. This branch
        // is unreachable for the constants above.
        #[allow(clippy::unwrap_used)]
        Histogram::new(1).unwrap()
    })
}

/// Top-level: resolve schedule, spawn topology, drive load, collect outcome.
///
/// Returns the `Report`. The `Outcome` carried inside maps to the exit code
/// the CLI uses for process exit (see `Outcome::exit_code`).
pub fn run(cfg: StressConfig) -> Result<Report, anyhow::Error> {
    run_inner(cfg, false)
}

/// Run until the configured end or Ctrl-C, then stop all clients and servers.
pub fn run_interruptible(cfg: StressConfig) -> Result<Report, anyhow::Error> {
    run_inner(cfg, true)
}

fn run_inner(cfg: StressConfig, interruptible: bool) -> Result<Report, anyhow::Error> {
    cfg.validate().map_err(anyhow::Error::msg)?;

    // --- Build runtimes (server, client, control). ---
    let server_rt = Builder::new_multi_thread()
        .worker_threads(cfg.server_threads)
        .thread_name("stress-server")
        .enable_all()
        .build()?;
    let client_rt = Builder::new_multi_thread()
        .worker_threads(cfg.client_threads)
        .thread_name("stress-client")
        .enable_all()
        .build()?;
    let control_rt = Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("stress-control")
        .enable_all()
        .build()?;

    // Register the signal listener before starting external children.
    let mut interrupt = pin!(async {
        if interruptible {
            tokio::signal::ctrl_c().await
        } else {
            pending().await
        }
    });
    let mut interruption = client_rt.block_on(async {
        tokio::select! {
            biased;
            result = interrupt.as_mut() => Some(result),
            () = ready(()) => None,
        }
    });

    // --- Resolve schedule. ---
    let schedule = resolve_schedule(&cfg)?;
    if let Some(path) = cfg.schedule_out.as_ref() {
        let json = serde_json::to_string_pretty(&schedule)?;
        std::fs::write(path, json)?;
    }

    // --- Supervisor channel. Created before topology spawn so the
    //     process topology can wire its per-child reapers to it via
    //     `set_liveness_tx`. Other topologies inherit the no-op default
    //     on the trait and ignore the wiring step.
    let (event_tx, event_rx) = mpsc::channel::<SupervisorEvent>(65_536);

    // --- Spawn topology on the server runtime. ---
    let grace = cfg.grace();
    let (controller, endpoints, server_handle): SpawnedTopology = match cfg.topology {
        TopologyKind::Mem => {
            let topo = server_rt.block_on(MemTopology::spawn(grace))?;
            let endpoints = topo.controller.endpoints();
            let server_handle = topo.server_handle;
            (Box::new(topo.controller), endpoints, server_handle)
        }
        TopologyKind::Raft => {
            let topo = server_rt.block_on(RaftTopology::spawn(cfg.nodes, grace))?;
            let endpoints = topo.controller.endpoints();
            // `RaftTopology` returns one server `JoinHandle<()>` per node,
            // whereas `SpawnedTopology` carries a single
            // `JoinHandle<Result<(), tsoracle_server::ServerError>>`. We treat
            // the first node's handle as the "primary" returned handle (after
            // wrapping it through an adapter task so the types line up) and
            // detach a tiny supervisor for each remaining node's handle so
            // they're reaped on shutdown. Per-node `ServerError`s are already
            // surfaced via `tracing::error!` inside `RaftTopology::spawn`'s
            // server task, so losing the typed error in the adapter is fine.
            let mut handles = topo.server_handles.into_iter();
            let first = handles
                .next()
                .ok_or_else(|| anyhow::anyhow!("raft topology returned zero server handles"))?;
            for extra in handles {
                server_rt.spawn(async move {
                    let _ = extra.await;
                });
            }
            let server_handle: tokio::task::JoinHandle<Result<(), tsoracle_server::ServerError>> =
                server_rt.spawn(async move {
                    let _ = first.await;
                    Ok(())
                });
            (Box::new(topo.controller), endpoints, server_handle)
        }
        TopologyKind::Process => {
            #[cfg(not(unix))]
            {
                anyhow::bail!("process topology is unix-only");
            }
            #[cfg(unix)]
            {
                let topo = server_rt.block_on(ProcessTopology::spawn_with_process_group(
                    cfg.nodes,
                    grace,
                    interruptible,
                ))?;
                let endpoints = topo.controller.endpoints();
                // Wire the per-child reaper tasks to the supervisor BEFORE
                // returning. set_liveness_tx is synchronous but spawns
                // tokio tasks internally, so we need a runtime context;
                // an `enter()` guard is enough — block_on isn't required
                // because no awaiting happens here.
                {
                    let _enter = server_rt.enter();
                    topo.controller.set_liveness_tx(event_tx.clone());
                }
                // No single server task to await — children are external
                // processes managed by the controller. Substitute a quick
                // Ok task so the `SpawnedTopology` tuple shape matches
                // mem/raft. Child deaths surface through the reapers'
                // `LivenessIncident::UnexpectedServerExit` events, not
                // through this handle.
                let server_handle: tokio::task::JoinHandle<
                    Result<(), tsoracle_server::ServerError>,
                > = server_rt.spawn(async { Ok(()) });
                let controller: Box<dyn ChaosController> = Box::new(topo.controller);
                (controller, endpoints, server_handle)
            }
        }
    };

    // --- Supervisor task on control runtime. ---
    let supervisor_handle = control_rt.spawn(Supervisor::new().run(event_rx));

    // --- Loadgen on the client runtime. ---
    let stop = Arc::new(AtomicBool::new(false));
    let transient_retries = Arc::new(AtomicU64::new(0));

    let mut controller_slot = Some(controller);

    let client_result = client_rt.block_on(async {
        let client = Arc::new(tsoracle_client::Client::connect(endpoints).await?);
        let mut handles = Vec::with_capacity(cfg.clients);

        for client_idx in 0..cfg.clients {
            let task_cfg = ClientTaskCfg {
                client_id: ClientId(client_idx as u32),
                client: client.clone(),
                batch_size: cfg.batch_size,
                warmup_iters: cfg.warmup,
                liveness_deadline: cfg.liveness_deadline,
                stop: stop.clone(),
                tx: event_tx.clone(),
                transient_retries: transient_retries.clone(),
            };
            handles.push((task_cfg.client_id, tokio::spawn(client_task(task_cfg))));
        }

        let t0 = Instant::now();

        // --ops mode is not yet wired; use the placeholder duration.
        let duration = cfg.duration.unwrap_or(Duration::from_secs(30));
        let end_run = async {
            if interruption.is_none() {
                tokio::select! {
                    () = tokio::time::sleep(duration) => {},
                    result = interrupt => interruption = Some(result),
                }
            }
        };

        let (client_errors, client_join_error) = drive_clients(
            &mut controller_slot,
            &schedule,
            &event_tx,
            t0,
            &stop,
            handles,
            end_run,
        )
        .await;

        anyhow::Ok((t0.elapsed(), client_errors, client_join_error))
    });

    // Shut down even when the client phase failed before starting any tasks.
    server_rt.block_on(async {
        if let Some(controller) = controller_slot.take() {
            controller.shutdown().await;
        }
        let _ = server_handle.await;
    });
    let (elapsed, client_errors, client_join_error) = client_result?;
    let interrupted = interruption.transpose()?.is_some();

    // Drop the outer event_tx so the supervisor sees channel closure.
    drop(event_tx);

    // Wait for supervisor to drain.
    let supervisor_outcome = control_rt
        .block_on(supervisor_handle)
        .map_err(|err| anyhow::anyhow!("supervisor join: {err:?}"))?;

    // Build report.
    let timestamps = supervisor_outcome.issued_observed;
    let batch_size = cfg.batch_size.max(1) as u64;
    let client_calls = timestamps / batch_size;
    let elapsed_secs = elapsed.as_secs_f64().max(1e-9);
    let throughput = Throughput {
        client_calls_per_sec: client_calls as f64 / elapsed_secs,
        timestamps_per_sec: timestamps as f64 / elapsed_secs,
    };
    let merged = &supervisor_outcome.latency;
    let latency = LatencyStats {
        p50: merged.value_at_quantile(0.50),
        p90: merged.value_at_quantile(0.90),
        p99: merged.value_at_quantile(0.99),
        p999: merged.value_at_quantile(0.999),
        min: merged.min(),
        max: merged.max(),
        mean: merged.mean() as u64,
    };
    let outcome = if interrupted {
        Outcome::Interrupted
    } else if !supervisor_outcome.violations.is_empty() {
        Outcome::InvariantViolation
    } else if let Some(kind) = client_join_error {
        Outcome::HarnessError { kind }
    } else if let Some(error) = client_errors.first() {
        Outcome::ProgrammerError {
            reason: format!("client {}: {}", error.client_id.0, error.reason),
        }
    } else {
        Outcome::Ok
    };

    let hostname_str = hostname().unwrap_or_else(|| "unknown".into());
    let topology = cfg.topology;
    let report = Report {
        config: cfg,
        git: GitInfo::capture(),
        hostname: hostname_str,
        topology,
        elapsed,
        recorded: RecordedCounts {
            client_calls,
            timestamps,
        },
        throughput,
        latency_per_call_us: latency,
        transient_retries: transient_retries.load(Ordering::Relaxed),
        client_errors,
        out_of_range_samples: 0,
        violations: supervisor_outcome.violations,
        chaos_events: supervisor_outcome.chaos_events,
        schedule,
        outcome,
    };

    Ok(report)
}

async fn drive_clients(
    controller_slot: &mut Option<Box<dyn ChaosController>>,
    schedule: &Schedule,
    event_tx: &mpsc::Sender<SupervisorEvent>,
    t0: Instant,
    stop: &AtomicBool,
    handles: Vec<ClientHandle>,
    end_run: impl Future<Output = ()>,
) -> (Vec<ClientTaskError>, Option<HarnessErrorKind>) {
    // Keep ownership through cancellation and every client join.
    let controller = controller_slot.take();
    let burst = async {
        if let Some(pause) = &schedule.loadgen_pause {
            tokio::time::sleep(pause.at).await;
            stop.store(true, Ordering::Relaxed);
            tokio::time::sleep(pause.dur).await;
            stop.store(false, Ordering::Relaxed);
        } else {
            pending::<()>().await
        }
    };
    let nemesis = async {
        if let Some(controller) = controller.as_deref() {
            play(schedule, controller, event_tx.clone(), t0).await;
        }
        // A completed schedule, including an empty one, leaves the load running.
        pending::<()>().await
    };
    tokio::select! {
        () = nemesis => {},
        () = end_run => {},
        () = burst => {},
    }
    stop.store(true, Ordering::Relaxed);

    let mut client_errors = Vec::new();
    let mut client_join_error = None;
    for (client_id, handle) in handles {
        let reason = match handle.await {
            Ok(Ok(_)) => continue,
            Ok(Err(error @ tsoracle_client::ClientError::Rpc(_))) => error.to_string(),
            Ok(Err(error)) => format!("{:#}", anyhow::Error::from(error)),
            Err(error) => {
                let reason = error.to_string();
                client_join_error.get_or_insert_with(|| {
                    let detail = format!("client {}: {reason}", client_id.0);
                    if error.is_panic() {
                        HarnessErrorKind::TokioTaskPanic {
                            task: "client",
                            detail,
                        }
                    } else {
                        HarnessErrorKind::HostFault { detail }
                    }
                });
                reason
            }
        };
        client_errors.push(ClientTaskError { client_id, reason });
    }
    *controller_slot = controller;
    let _ = event_tx.send(SupervisorEvent::End).await;
    (client_errors, client_join_error)
}

/// Self-test entry point: like `run` but forces an `InvariantViolation`
/// outcome. Used by CI as a positive control for the report + exit-code
/// pipeline. Returns a `Report` whose `outcome` MUST be
/// `Outcome::InvariantViolation`.
pub fn run_inject_violation(cfg: StressConfig) -> Result<Report, anyhow::Error> {
    inject_violation_with(cfg, run)
}

/// Run the invariant violation self-test with interrupt handling.
pub fn run_inject_violation_interruptible(cfg: StressConfig) -> Result<Report, anyhow::Error> {
    inject_violation_with(cfg, run_interruptible)
}

fn inject_violation_with(
    mut cfg: StressConfig,
    run: impl FnOnce(StressConfig) -> Result<Report, anyhow::Error>,
) -> Result<Report, anyhow::Error> {
    cfg.duration = Some(Duration::from_secs(3));
    let mut report = run(cfg)?;
    if matches!(report.outcome, Outcome::Interrupted) {
        return Ok(report);
    }
    report.violations.push(crate::violation::Violation {
        kind: crate::violation::ViolationKind::Monotonicity {
            prev: tsoracle_core::Timestamp(u64::MAX),
            got: tsoracle_core::Timestamp(1),
            sample: crate::sample::IssuedSample {
                client_id: ClientId(0),
                batch_id: 0,
                batch_idx: 0,
                is_last: true,
                ts: tsoracle_core::Timestamp(1),
                issued_at: Instant::now(),
                recv_time: Instant::now(),
            },
        },
        at: Instant::now(),
    });
    report.outcome = Outcome::InvariantViolation;
    Ok(report)
}

/// Re-run from a saved schedule. Pins the schedule's source (named or
/// random-seeded) and replays the ops bit-for-bit.
pub fn load_schedule(path: &std::path::Path) -> Result<Schedule, anyhow::Error> {
    let raw = std::fs::read_to_string(path)?;
    let schedule: Schedule = serde_json::from_str(&raw)?;
    Ok(schedule)
}

fn resolve_schedule(cfg: &StressConfig) -> Result<Schedule, anyhow::Error> {
    let total = cfg
        .duration
        .or_else(|| cfg.ops.map(|_| Duration::from_secs(30)))
        .ok_or_else(|| anyhow::anyhow!("config has neither duration nor ops"))?;
    match &cfg.scenario {
        ScenarioKind::Named(name) => scenario::build(name, total).map_err(anyhow::Error::msg),
        ScenarioKind::Random { seed } => {
            let params = RandomParams {
                mean_gap: Duration::from_millis(500),
                total,
                weight_kill: 1.0,
                weight_pause: 1.0,
                weight_failpoint: 0.5,
            };
            Ok(random::build(*seed, params))
        }
    }
}

fn hostname() -> Option<String> {
    std::process::Command::new("hostname")
        .output()
        .ok()
        .and_then(|out| {
            if out.status.success() {
                Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
            } else {
                None
            }
        })
        .filter(|host| !host.is_empty())
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use crate::chaos::{ChaosEvent, ChaosOp};
    use crate::schedule::{ScheduleSource, ScheduledOp};
    use crate::topology::{NodeId, mem::MemController};
    use async_trait::async_trait;
    use tokio::sync::{Notify, Semaphore};

    struct PausingController {
        server: MemController,
        started: Arc<Notify>,
        cancelled: Arc<Semaphore>,
        lifetime: Arc<()>,
    }

    #[async_trait]
    impl ChaosController for PausingController {
        async fn pause_leader(&self, _: Duration) -> ChaosEvent {
            struct OnCancel<'a>(&'a Semaphore);

            impl Drop for OnCancel<'_> {
                fn drop(&mut self) {
                    self.0.add_permits(2);
                }
            }

            let _on_cancel = OnCancel(&self.cancelled);
            self.started.notify_one();
            std::future::pending().await
        }

        async fn kill_leader(&self) -> ChaosEvent {
            unreachable!()
        }

        async fn arm_failpoint(&self, _: &str, _: &str) -> ChaosEvent {
            unreachable!()
        }

        async fn disarm_failpoint(&self, _: &str) -> ChaosEvent {
            unreachable!()
        }

        fn endpoints(&self) -> Vec<String> {
            self.server.endpoints()
        }

        fn current_leader(&self) -> Option<NodeId> {
            self.server.current_leader()
        }

        async fn shutdown(self: Box<Self>) {
            Box::new(self.server).shutdown().await;
        }
    }

    #[tokio::test]
    async fn cancelled_nemesis_keeps_server_alive_until_all_clients_end() {
        let topology = MemTopology::spawn(Duration::ZERO).await.unwrap();
        let started = Arc::new(Notify::new());
        let cancelled = Arc::new(Semaphore::new(0));
        let controller = PausingController {
            server: topology.controller,
            started: started.clone(),
            cancelled: cancelled.clone(),
            lifetime: Arc::new(()),
        };
        let lifetime = Arc::downgrade(&controller.lifetime);
        let client = Arc::new(
            tsoracle_client::Client::connect(controller.endpoints())
                .await
                .unwrap(),
        );
        let mut slot: Option<Box<dyn ChaosController>> = Some(Box::new(controller));
        let handles = (0..2)
            .map(|id| {
                let client = client.clone();
                let cancelled = cancelled.clone();
                let lifetime = lifetime.clone();
                let task = tokio::spawn(async move {
                    cancelled.acquire().await.unwrap().forget();
                    assert!(
                        lifetime.upgrade().is_some(),
                        "controller dropped before client {id}"
                    );
                    client.get_ts().await.map(|ts| ts.0)
                });
                (ClientId(id), task)
            })
            .collect();
        let schedule = Schedule {
            source: ScheduleSource::Named {
                scenario: "test".into(),
            },
            ops: vec![ScheduledOp {
                at: Duration::ZERO,
                op: ChaosOp::PauseLeader {
                    dur: Duration::from_secs(60),
                },
            }],
            total: Duration::from_secs(1),
            loadgen_pause: None,
        };
        let (event_tx, _event_rx) = mpsc::channel(1);
        let stop = AtomicBool::new(false);
        // End the run only after the operation starts. It can only end by cancellation.
        let (errors, join_error) = tokio::time::timeout(
            Duration::from_secs(10),
            drive_clients(
                &mut slot,
                &schedule,
                &event_tx,
                Instant::now(),
                &stop,
                handles,
                started.notified(),
            ),
        )
        .await
        .expect("clients did not finish");

        assert!(stop.load(Ordering::Relaxed));
        assert!(errors.is_empty(), "{errors:?}, {join_error:?}");
        slot.take().expect("controller returned").shutdown().await;
        tokio::time::timeout(Duration::from_secs(10), topology.server_handle)
            .await
            .expect("server did not stop")
            .unwrap()
            .unwrap();
        assert!(lifetime.upgrade().is_none());
    }
}

#[cfg(test)]
mod parse_count_tests {
    use super::parse_count;

    #[test]
    fn plain_number() {
        assert_eq!(parse_count("1").unwrap(), 1);
    }
    #[test]
    fn k_suffix() {
        assert_eq!(parse_count("1k").unwrap(), 1_000);
    }
    #[test]
    fn m_suffix() {
        assert_eq!(parse_count("2m").unwrap(), 2_000_000);
    }
    #[test]
    fn g_suffix() {
        assert_eq!(parse_count("1g").unwrap(), 1_000_000_000);
    }
    #[test]
    fn underscores() {
        assert_eq!(parse_count("1_500k").unwrap(), 1_500_000);
    }
    #[test]
    fn empty_rejected() {
        assert!(parse_count("").is_err());
    }
    #[test]
    fn uppercase_rejected() {
        assert!(parse_count("1K").is_err());
    }
    #[test]
    fn bare_suffix_rejected() {
        let err = parse_count("k").unwrap_err();
        assert!(err.contains("no digits"), "got: {err}");
    }
    #[test]
    fn non_numeric_rejected() {
        let err = parse_count("abc").unwrap_err();
        assert!(err.contains("invalid number"), "got: {err}");
    }
    #[test]
    fn overflow_rejected() {
        // 999...g (max u64 is ~1.8e19, so 99e9 base * 1e9 multiplier overflows).
        let err = parse_count("99999999999g").unwrap_err();
        assert!(err.contains("overflow"), "got: {err}");
    }
}

#[cfg(test)]
mod resolve_schedule_tests {
    use super::*;
    use crate::config::{ScenarioKind, TopologyKind};
    use std::net::SocketAddr;

    fn cfg_with(scenario: ScenarioKind, duration: Option<Duration>) -> StressConfig {
        StressConfig {
            topology: TopologyKind::Mem,
            scenario,
            duration,
            ops: None,
            clients: 1,
            batch_size: 1,
            warmup: 1,
            client_threads: 1,
            server_threads: 1,
            liveness_deadline: Duration::from_secs(5),
            grace_mem: Duration::from_millis(100),
            grace_raft: Duration::from_millis(750),
            grace_process: Duration::from_secs(2),
            nodes: 1,
            bind: "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
            json: false,
            json_stream: false,
            print_interval: Duration::from_secs(1),
            seed: 0,
            schedule_out: None,
            ci_smoke: false,
        }
    }

    #[test]
    fn random_scenario_resolves_to_random_source() {
        let cfg = cfg_with(
            ScenarioKind::Random { seed: 42 },
            Some(Duration::from_secs(10)),
        );
        let s = resolve_schedule(&cfg).unwrap();
        match s.source {
            crate::schedule::ScheduleSource::Random { seed, .. } => assert_eq!(seed, 42),
            other => panic!("expected Random source, got {other:?}"),
        }
    }

    #[test]
    fn named_scenario_resolves_via_catalog() {
        let cfg = cfg_with(
            ScenarioKind::Named("steady".into()),
            Some(Duration::from_secs(10)),
        );
        let s = resolve_schedule(&cfg).unwrap();
        match s.source {
            crate::schedule::ScheduleSource::Named { scenario } => {
                assert_eq!(scenario, "steady");
            }
            other => panic!("expected Named source, got {other:?}"),
        }
    }

    #[test]
    fn unknown_named_scenario_errors() {
        let cfg = cfg_with(
            ScenarioKind::Named("does-not-exist".into()),
            Some(Duration::from_secs(10)),
        );
        assert!(resolve_schedule(&cfg).is_err());
    }

    #[test]
    fn no_duration_and_no_ops_errors() {
        let cfg = cfg_with(ScenarioKind::Named("steady".into()), None);
        let err = resolve_schedule(&cfg).unwrap_err().to_string();
        assert!(err.contains("neither duration nor ops"), "got: {err}");
    }

    #[test]
    fn ops_only_uses_default_total() {
        // `ops`-only mode (no duration) takes the 30s placeholder total.
        let mut cfg = cfg_with(ScenarioKind::Named("steady".into()), None);
        cfg.ops = Some(1_000);
        let s = resolve_schedule(&cfg).unwrap();
        assert!(matches!(
            s.source,
            crate::schedule::ScheduleSource::Named { .. }
        ));
    }
}

#[cfg(test)]
mod load_schedule_tests {
    use super::*;
    use crate::schedule::{Schedule, ScheduleSource};
    use std::io::Write;

    #[test]
    fn load_schedule_round_trips_from_disk() {
        let original = Schedule {
            source: ScheduleSource::Named {
                scenario: "killer-loop".into(),
            },
            ops: Vec::new(),
            total: Duration::from_secs(15),
            loadgen_pause: None,
        };
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(serde_json::to_string(&original).unwrap().as_bytes())
            .unwrap();
        let loaded = load_schedule(file.path()).unwrap();
        assert_eq!(loaded.total, Duration::from_secs(15));
        match loaded.source {
            ScheduleSource::Named { scenario } => assert_eq!(scenario, "killer-loop"),
            _ => panic!("wrong source"),
        }
    }

    #[test]
    fn load_schedule_errors_on_missing_file() {
        assert!(load_schedule(std::path::Path::new("/no/such/path.json")).is_err());
    }

    #[test]
    fn load_schedule_errors_on_invalid_json() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"not json").unwrap();
        assert!(load_schedule(file.path()).is_err());
    }
}

#[cfg(test)]
mod histogram_tests {
    use super::*;

    #[test]
    fn new_histogram_has_expected_bounds() {
        let h = new_histogram();
        assert_eq!(h.high(), HISTO_MAX_US);
        assert_eq!(h.low(), 1);
    }
}
