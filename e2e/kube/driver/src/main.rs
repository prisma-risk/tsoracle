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

mod seq_tracker;
mod tracker;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use tonic::transport::{Certificate, ClientTlsConfig, Identity};
use tsoracle_client::{ClientBuilder, RetryPolicy};

use crate::seq_tracker::SeqTracker;
use crate::tracker::Tracker;

#[derive(Clone, Debug, ValueEnum, PartialEq, Eq)]
enum Mode {
    /// Probe each endpoint in turn; every one must serve or redirect to success.
    ColdStart,
    /// Hammer one client for a fixed duration; emit a sentinel on first success.
    Soak,
    /// Soak variant for the mixed-version rollout: sustain load with the same
    /// zero-monotonicity-violation invariant and 0.05% error tolerance while
    /// the orchestrator rolls a subset of replicas to the next image and drives
    /// activation. Prints a distinct sentinel (`mixed-version-soak: first GetTs
    /// ok`) so the orchestrator only perturbs the cluster after load is provably
    /// live. The driver itself is a pure observer of monotonicity — it does not
    /// perform the rollout or the activation; the orchestrator does.
    MixedVersionSoak,
    /// Soak variant for the SIGKILL-leader assertion (issue #485): sustain load
    /// with the same zero-monotonicity-violation invariant and the same final
    /// error tolerance ([`MAX_SIGKILL_SOAK_ERROR_RATE`]) while the orchestrator
    /// force-deletes the current leader pod (`kubectl delete pod ... --force
    /// --grace-period=0`) and waits for the StatefulSet to bring a replacement
    /// up. Distinct sentinel (`sigkill-soak: first GetTs ok`) so the
    /// orchestrator only severs the leader once load is provably live. The
    /// driver remains a pure observer of monotonicity; the orchestrator picks
    /// the leader and issues the kill.
    SigkillSoak,
    /// Soak variant for the dynamic-membership assertion (issue #487): sustain
    /// load with the same zero-monotonicity-violation invariant and the
    /// graceful [`MAX_SOAK_ERROR_RATE`] budget while the orchestrator scales
    /// the StatefulSet by one, runs `tsoracle admin add-learner`, `promote`,
    /// and `remove` against the leader, and verifies the load stays live and
    /// monotone throughout. Distinct sentinel (`membership-soak: first GetTs
    /// ok`) so the orchestrator only begins the membership churn after load
    /// is provably live. openraft-only — the file driver returns `AdminError::Unsupported`.
    /// The driver remains a pure observer; the orchestrator drives every
    /// membership transition over the loopback admin port via `kubectl exec`.
    MembershipSoak,
    /// One-shot GetSeq probe used by the mixed-version orchestrator to assert
    /// the activation transition: before activation it must observe
    /// `--seq-expect=failed-precondition`; after activation, `--seq-expect=served`.
    /// Uses the client's leader-hint routing so it reaches the leader.
    GetSeqProbe,
    /// One-shot GetSeqBatch probe used by the mixed-version orchestrator to
    /// assert the batch-format (write version 6) activation transition: before
    /// activation it must observe `--seq-expect=failed-precondition`; after, a
    /// served batch of blocks for two distinct keys. The single-key dense path
    /// (write version 5) may already be active when this runs — only the batch
    /// path gates on write version 6.
    GetSeqBatchProbe,
}

#[derive(Clone, Debug, ValueEnum, PartialEq, Eq)]
enum SeqExpect {
    /// GetSeq must be refused with gRPC FAILED_PRECONDITION (not activated).
    FailedPrecondition,
    /// GetSeq must return a served block.
    Served,
}

#[derive(Parser, Debug)]
#[command(name = "kube-e2e-driver")]
struct Cli {
    #[arg(long, value_enum)]
    mode: Mode,

    /// Comma-separated bare `host:port` endpoints. cold-start probes each in
    /// turn; soak builds one client over all of them.
    #[arg(long, value_delimiter = ',', required = true)]
    endpoints: Vec<String>,

    /// cold-start: number of GetTs calls per endpoint.
    #[arg(long, default_value_t = 5)]
    count: u32,

    /// soak: how long to sustain load, in seconds.
    #[arg(long, default_value_t = 120)]
    duration_secs: u64,

    /// CA cert (PEM) used to trust the cluster's client-API server cert.
    /// Setting this enables TLS on every endpoint; bare `host:port` entries
    /// in `--endpoints` are dialled as `https://host:port` and SNI matches the
    /// host component (the chart's leaf cert covers each pod FQDN as a SAN).
    /// Issue #483 TLS cell: required.
    #[arg(long)]
    tls_ca: Option<PathBuf>,

    /// Client identity cert (PEM) for the optional client-mTLS path. Must be
    /// paired with `--tls-key`. The default chart deployment runs with
    /// `tls.clientMtls=false`, in which case server-auth alone is sufficient
    /// and this flag is omitted.
    #[arg(long, requires = "tls_key")]
    tls_cert: Option<PathBuf>,

    /// Client identity private key (PEM); paired with `--tls-cert`.
    #[arg(long, requires = "tls_cert")]
    tls_key: Option<PathBuf>,

    /// get-seq-probe: the dense key to probe.
    #[arg(long, default_value = "orders")]
    seq_key: String,

    /// get-seq-probe: the expected outcome.
    #[arg(long, value_enum, default_value_t = SeqExpect::Served)]
    seq_expect: SeqExpect,
}

/// Soak error budget: monotonicity is the hard invariant (zero tolerance), but
/// a graceful rolling restart has an irreducible window where an in-flight RPC
/// to a terminating pod is severed (a transport error the client's retry cannot
/// always mask, fanned out across coalesced waiters). 0.05% leaves ~18x
/// headroom above the baseline observed in a local kind run (1 / 37,410 ≈
/// 0.0027%) while still catching a real regression.
const MAX_SOAK_ERROR_RATE: f64 = 0.0005;

/// SIGKILL-leader soak error budget. A force-deleted leader severs every
/// in-flight RPC to that pod at once (no graceful shutdown, no
/// `transfer_leader`, no draining), so this was expected to require a looser
/// budget than the graceful soak. In practice the client's retry +
/// leader-redirect masks the entire kill window: a local kind baseline saw
/// 0 / 71,261 errors (0.0000%). 0.05% (same as the graceful soak) is the
/// tightest budget the baseline supports while leaving room for transport-
/// layer jitter that the test cluster's network might not exhibit.
const MAX_SIGKILL_SOAK_ERROR_RATE: f64 = 0.0005;

/// A budget generous enough that a single-pod restart's brief re-election is
/// masked by the client's retry + leader-redirect, so a "final error" really
/// means the client gave up.
fn generous_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 50,
        overall_deadline: Duration::from_secs(20),
        ..RetryPolicy::default()
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let tls = build_tls_config(
        cli.tls_ca.as_deref(),
        cli.tls_cert.as_deref(),
        cli.tls_key.as_deref(),
    )?;
    let passed = match cli.mode {
        Mode::ColdStart => run_cold_start(&cli.endpoints, cli.count, tls).await?,
        Mode::Soak => run_soak(&cli.endpoints, Duration::from_secs(cli.duration_secs), tls).await?,
        Mode::MixedVersionSoak => {
            run_mixed_version_soak(&cli.endpoints, Duration::from_secs(cli.duration_secs), tls)
                .await?
        }
        Mode::SigkillSoak => {
            run_sigkill_soak(&cli.endpoints, Duration::from_secs(cli.duration_secs), tls).await?
        }
        Mode::MembershipSoak => {
            run_membership_soak(&cli.endpoints, Duration::from_secs(cli.duration_secs), tls).await?
        }
        Mode::GetSeqProbe => {
            run_get_seq_probe(&cli.endpoints, &cli.seq_key, &cli.seq_expect, tls).await?
        }
        Mode::GetSeqBatchProbe => {
            run_get_seq_batch_probe(&cli.endpoints, &cli.seq_expect, tls).await?
        }
    };
    if !passed {
        std::process::exit(1);
    }
    Ok(())
}

/// Build the optional TLS config for the in-cluster driver client. Returns
/// `Ok(None)` when no TLS flags are set (plaintext smoke path), `Ok(Some(cfg))`
/// with a CA trust root and, if the `--tls-cert` / `--tls-key` pair was
/// supplied, a client identity for mTLS.
///
/// Files are read eagerly so a bad path fails the Job immediately rather than
/// surfacing as a confusing "transport error" on the first GetTs — tonic's
/// `from_pem` constructors do not parse until the channel is actually built,
/// and even then a malformed PEM tends to surface as a generic connect error.
fn build_tls_config(
    ca: Option<&std::path::Path>,
    cert: Option<&std::path::Path>,
    key: Option<&std::path::Path>,
) -> Result<Option<ClientTlsConfig>> {
    let Some(ca_path) = ca else {
        // No CA → plaintext. clap's `requires` keeps cert/key from arriving
        // alone, but a CA-less cert+key would be meaningless: there's no
        // trust root to validate the server with.
        if cert.is_some() || key.is_some() {
            bail!("--tls-cert/--tls-key require --tls-ca (no trust root without a CA)");
        }
        return Ok(None);
    };
    let ca_pem = std::fs::read(ca_path).with_context(|| format!("read {}", ca_path.display()))?;
    let mut cfg = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca_pem));
    if let (Some(cert_path), Some(key_path)) = (cert, key) {
        let cert_pem =
            std::fs::read(cert_path).with_context(|| format!("read {}", cert_path.display()))?;
        let key_pem =
            std::fs::read(key_path).with_context(|| format!("read {}", key_path.display()))?;
        cfg = cfg.identity(Identity::from_pem(cert_pem, key_pem));
    }
    Ok(Some(cfg))
}

/// Apply an optional TLS config to a `ClientBuilder`. Pulled out so the three
/// call sites all opt in identically.
fn apply_tls(builder: ClientBuilder, tls: Option<ClientTlsConfig>) -> ClientBuilder {
    match tls {
        Some(cfg) => builder.tls_config(cfg),
        None => builder,
    }
}

/// Probe each ordinal endpoint independently. A fresh single-endpoint client
/// forces traffic at that specific pod; a follower replies with a leader-hint
/// the in-cluster client follows. Any endpoint that cannot ultimately produce a
/// timestamp fails the run, which is what proves all three nodes participate.
async fn run_cold_start(
    endpoints: &[String],
    count: u32,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    let mut tracker: Tracker<_> = Tracker::new();
    for endpoint in endpoints {
        let builder =
            ClientBuilder::endpoints(vec![endpoint.clone()]).retry_policy(generous_policy());
        let client = apply_tls(builder, tls.clone())
            .build()
            .await
            .with_context(|| format!("build client for {endpoint}"))?;
        for _ in 0..count {
            match client.get_ts().await {
                Ok(ts) => tracker.record_ok(ts),
                Err(error) => {
                    eprintln!("cold-start: {endpoint} get_ts error: {error}");
                    tracker.record_err();
                }
            }
        }
    }
    Ok(tracker.report("cold-start"))
}

/// Sustain GetTs load across the whole list for `duration`. Prints a sentinel
/// on the first success so the workflow knows load is live before it restarts
/// the StatefulSet.
async fn run_soak(
    endpoints: &[String],
    duration: Duration,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    sustain_load(endpoints, duration, "soak", MAX_SOAK_ERROR_RATE, tls).await
}

/// Sustain GetTs load while the orchestrator performs a mixed-version rolling
/// restart and drives activation. Identical invariants to [`run_soak`] — zero
/// monotonicity violations, final error rate below [`MAX_SOAK_ERROR_RATE`] —
/// because timestamp monotonicity is exactly the property a format activation
/// must not break. The distinct sentinel (`mixed-version-soak: first GetTs ok`)
/// lets the orchestrator sequence the partial upgrade + activation only after
/// load is provably live, mirroring how the existing soak lane sequences a
/// rolling restart.
async fn run_mixed_version_soak(
    endpoints: &[String],
    duration: Duration,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    sustain_load_with_seq(endpoints, duration, tls).await
}

/// Sustain GetTs load while the orchestrator force-deletes the current leader
/// pod. Same zero-monotonicity-violation invariant as the other soak modes,
/// against [`MAX_SIGKILL_SOAK_ERROR_RATE`] — which the kind baseline showed
/// the client's retry + leader-redirect masks entirely (0 errors observed).
/// The distinct sentinel (`sigkill-soak: first GetTs ok`) lets the orchestrator
/// only kill the leader after load is provably live.
async fn run_sigkill_soak(
    endpoints: &[String],
    duration: Duration,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    sustain_load(
        endpoints,
        duration,
        "sigkill-soak",
        MAX_SIGKILL_SOAK_ERROR_RATE,
        tls,
    )
    .await
}

/// Sustain GetTs load while the orchestrator scales the StatefulSet by one,
/// adds the new replica as a learner (`add-learner` blocks until catch-up),
/// promotes it to voter, and removes a pre-existing non-leader voter. Same
/// zero-monotonicity-violation invariant and graceful [`MAX_SOAK_ERROR_RATE`]
/// budget as [`run_soak`] — none of the membership ops sever an active client
/// connection (the leader stays leader, the removed voter is not the
/// leader). The distinct sentinel (`membership-soak: first GetTs ok`) lets
/// the orchestrator only begin the churn after load is provably live.
async fn run_membership_soak(
    endpoints: &[String],
    duration: Duration,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    sustain_load(
        endpoints,
        duration,
        "membership-soak",
        MAX_SOAK_ERROR_RATE,
        tls,
    )
    .await
}

/// Shared body of the three soak modes. The `label` is the per-mode prefix
/// used in the first-success sentinel, the per-error log line, and the final-
/// verdict tracker report — so the orchestrator can grep for the right mode
/// unambiguously. `max_error_rate` is passed through to the tracker so each
/// mode can pick its own budget against its baseline.
async fn sustain_load(
    endpoints: &[String],
    duration: Duration,
    label: &str,
    max_error_rate: f64,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    let builder = ClientBuilder::endpoints(endpoints.to_vec()).retry_policy(generous_policy());
    let client = apply_tls(builder, tls)
        .build()
        .await
        .with_context(|| format!("build {label} client"))?;
    let mut tracker: Tracker<_> = Tracker::new();
    let mut announced = false;
    // The deadline is checked before each call, so the loop can overrun by up
    // to one client `overall_deadline` (the in-flight get_ts) against a fully
    // unreachable cluster; size any Job activeDeadlineSeconds with that slack.
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        match client.get_ts().await {
            Ok(ts) => {
                if !announced {
                    println!("{label}: first GetTs ok");
                    announced = true;
                }
                tracker.record_ok(ts);
            }
            Err(error) => {
                eprintln!("{label}: get_ts error: {error}");
                tracker.record_err();
            }
        }
    }
    Ok(tracker.report_within_error_tolerance(label, max_error_rate))
}

/// Mixed-version soak body: sustain GetTs load while also probing GetSeq
/// gaplessness. GetSeq is isolated to this function (not in [`sustain_load`])
/// so the other soak modes (Soak, SigkillSoak, MembershipSoak) are unaffected.
/// The `SeqTracker` observes the FAILED_PRECONDITION→served transition: pre-
/// activation calls record as `not_serving` (not errors); post-activation calls
/// must be gapless.  Both the GetTs monotonicity verdict and the SeqTracker
/// verdict must pass for the soak to pass.
async fn sustain_load_with_seq(
    endpoints: &[String],
    duration: Duration,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    use tsoracle_client::ClientError;

    let builder = ClientBuilder::endpoints(endpoints.to_vec()).retry_policy(generous_policy());
    let client = apply_tls(builder, tls)
        .build()
        .await
        .context("build mixed-version-soak client")?;
    let mut tracker: Tracker<_> = Tracker::new();
    let mut seq = SeqTracker::new();
    let mut announced = false;
    // The deadline is checked before each call, so the loop can overrun by up
    // to one client `overall_deadline` (the in-flight get_ts) against a fully
    // unreachable cluster; size any Job activeDeadlineSeconds with that slack.
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        match client.get_ts().await {
            Ok(ts) => {
                if !announced {
                    println!("mixed-version-soak: first GetTs ok");
                    announced = true;
                }
                tracker.record_ok(ts);
            }
            Err(error) => {
                eprintln!("mixed-version-soak: get_ts error: {error}");
                tracker.record_err();
            }
        }
        match client.get_seq("orders", 1).await {
            Ok(block) => seq.record_block("orders", block.start, block.count),
            // Pre-activation: not-activated (or routed to a v4-only leader that
            // lacks the RPC) is an expected state, not an error.
            Err(ClientError::Rpc(status))
                if matches!(
                    status.code(),
                    tonic::Code::FailedPrecondition | tonic::Code::Unimplemented
                ) =>
            {
                seq.record_not_serving()
            }
            // Non-idempotent ambiguity: contiguity barrier, counts to error budget.
            Err(ClientError::SeqUncertain) => seq.record_uncertain("orders"),
            Err(error) => {
                eprintln!("mixed-version-soak: get_seq error: {error}");
                seq.record_err();
            }
        }
        // Batch probe: exercises GetSeqBatch across the v5→v6 activation boundary.
        // Pre-activation (DenseBatchNotActivated / no RPC on old nodes) is
        // expected — classified as not-serving, not an error.  Post-activation
        // the two keys are tracked independently for gaplessness.
        match client
            .get_seq_batch(&[("orders-a", 1), ("orders-b", 1)])
            .await
        {
            Ok(blocks) => {
                for (key, block) in [("orders-a", &blocks[0]), ("orders-b", &blocks[1])] {
                    seq.record_block(key, block.start, block.count);
                }
            }
            // Pre-activation (batch format not yet active, or routed to a node
            // without the RPC) is an expected state, not an error.
            Err(ClientError::Rpc(status))
                if matches!(
                    status.code(),
                    tonic::Code::FailedPrecondition | tonic::Code::Unimplemented
                ) =>
            {
                seq.record_not_serving()
            }
            Err(ClientError::SeqUncertain) => {
                seq.record_uncertain("orders-a");
                seq.record_uncertain("orders-b");
            }
            Err(error) => {
                eprintln!("mixed-version-soak: get_seq_batch error: {error}");
                seq.record_err();
            }
        }
    }
    let ts_ok = tracker.report_within_error_tolerance("mixed-version-soak", MAX_SOAK_ERROR_RATE);
    let seq_ok = seq.report_within_error_tolerance("mixed-version-soak-seq", MAX_SOAK_ERROR_RATE);
    Ok(ts_ok && seq_ok)
}

async fn run_get_seq_probe(
    endpoints: &[String],
    key: &str,
    expect: &SeqExpect,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    use tsoracle_client::ClientError;

    let builder = ClientBuilder::endpoints(endpoints.to_vec()).retry_policy(generous_policy());
    let client = apply_tls(builder, tls)
        .build()
        .await
        .context("build get-seq-probe client")?;

    let result = client.get_seq(key, 1).await;
    match (expect, &result) {
        (SeqExpect::Served, Ok(block)) => {
            println!(
                "get-seq-probe: SERVED key={key} start={} count={} -> PASS",
                block.start, block.count
            );
            Ok(true)
        }
        (SeqExpect::FailedPrecondition, Err(ClientError::Rpc(status)))
            if status.code() == tonic::Code::FailedPrecondition =>
        {
            println!("get-seq-probe: FAILED_PRECONDITION (not activated) -> PASS");
            Ok(true)
        }
        (expect, other) => {
            eprintln!("get-seq-probe: expected {expect:?} but got {other:?} -> FAIL");
            Ok(false)
        }
    }
}

/// One-shot `GetSeqBatch` probe for the mixed-version orchestrator's write
/// version 6 (batch) activation assertion. Mirrors [`run_get_seq_probe`] but
/// exercises the atomic multi-key path over two distinct keys. `Served` asserts
/// a gapless block per key; `FailedPrecondition` asserts the pre-activation
/// `DenseBatchNotActivated` rejection.
async fn run_get_seq_batch_probe(
    endpoints: &[String],
    expect: &SeqExpect,
    tls: Option<ClientTlsConfig>,
) -> Result<bool> {
    use tsoracle_client::ClientError;

    let builder = ClientBuilder::endpoints(endpoints.to_vec()).retry_policy(generous_policy());
    let client = apply_tls(builder, tls)
        .build()
        .await
        .context("build get-seq-batch-probe client")?;

    let result = client
        .get_seq_batch(&[("orders-a", 1), ("orders-b", 1)])
        .await;
    match (expect, &result) {
        (SeqExpect::Served, Ok(blocks)) => {
            println!(
                "get-seq-batch-probe: SERVED {} blocks (orders-a start={}, orders-b start={}) -> PASS",
                blocks.len(),
                blocks[0].start,
                blocks[1].start
            );
            Ok(true)
        }
        (SeqExpect::FailedPrecondition, Err(ClientError::Rpc(status)))
            if status.code() == tonic::Code::FailedPrecondition =>
        {
            println!("get-seq-batch-probe: FAILED_PRECONDITION (batch not activated) -> PASS");
            Ok(true)
        }
        (expect, other) => {
            eprintln!("get-seq-batch-probe: expected {expect:?} but got {other:?} -> FAIL");
            Ok(false)
        }
    }
}

#[cfg(test)]
mod cli_tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn cold_start_mode_parses() {
        let cli = Cli::parse_from([
            "kube-e2e-driver",
            "--mode=cold-start",
            "--endpoints=a:5051,b:5051,c:5051",
            "--count=3",
        ]);
        assert_eq!(cli.mode, Mode::ColdStart);
        assert_eq!(cli.endpoints.len(), 3);
        assert_eq!(cli.count, 3);
    }

    #[test]
    fn soak_mode_parses() {
        let cli = Cli::parse_from([
            "kube-e2e-driver",
            "--mode=soak",
            "--endpoints=a:5051,b:5051,c:5051",
            "--duration-secs=30",
        ]);
        assert_eq!(cli.mode, Mode::Soak);
        assert_eq!(cli.duration_secs, 30);
    }

    #[test]
    fn mixed_version_soak_mode_parses() {
        // The new mode shares the CLI surface of `soak` (a list of endpoints
        // + a duration); the orchestrator only needs to switch the value of
        // `--mode` and route to a job manifest using the matching sentinel.
        let cli = Cli::parse_from([
            "kube-e2e-driver",
            "--mode=mixed-version-soak",
            "--endpoints=a:5051,b:5051,c:5051",
            "--duration-secs=180",
        ]);
        assert_eq!(cli.mode, Mode::MixedVersionSoak);
        assert_eq!(cli.endpoints.len(), 3);
        assert_eq!(cli.duration_secs, 180);
    }

    #[test]
    fn sigkill_soak_mode_parses() {
        // Like the other soaks, the SIGKILL mode shares the soak CLI surface;
        // only `--mode` differs. The orchestrator picks the leader pod via
        // `tsoracle admin members` (loopback admin port; see issue #485) and
        // routes traffic at the same three replica endpoints the soak uses.
        let cli = Cli::parse_from([
            "kube-e2e-driver",
            "--mode=sigkill-soak",
            "--endpoints=a:5051,b:5051,c:5051",
            "--duration-secs=180",
        ]);
        assert_eq!(cli.mode, Mode::SigkillSoak);
        assert_eq!(cli.endpoints.len(), 3);
        assert_eq!(cli.duration_secs, 180);
    }

    #[test]
    fn membership_soak_mode_parses() {
        // Membership-soak shares the soak CLI surface; the orchestrator drives
        // the add-learner/promote/remove sequence through `kubectl exec
        // LEADER_POD -- tsoracle admin ... --endpoint http://127.0.0.1:51002`
        // (the chart's loopback-only admin bind). The endpoints list is the
        // three original replicas; the new pod tsoracle-3 reaches the client
        // via leader-hint after promote.
        let cli = Cli::parse_from([
            "kube-e2e-driver",
            "--mode=membership-soak",
            "--endpoints=a:5051,b:5051,c:5051",
            "--duration-secs=180",
        ]);
        assert_eq!(cli.mode, Mode::MembershipSoak);
        assert_eq!(cli.endpoints.len(), 3);
        assert_eq!(cli.duration_secs, 180);
    }

    #[test]
    fn tls_ca_alone_parses() {
        // The TLS-cell server-auth-only path: only `--tls-ca` is needed because
        // the chart default is `tls.clientMtls=false`.
        let cli = Cli::parse_from([
            "kube-e2e-driver",
            "--mode=soak",
            "--endpoints=a:5051",
            "--tls-ca=/etc/tsoracle/tls/ca.crt",
        ]);
        assert_eq!(
            cli.tls_ca.as_deref(),
            Some(std::path::Path::new("/etc/tsoracle/tls/ca.crt"))
        );
        assert!(cli.tls_cert.is_none());
        assert!(cli.tls_key.is_none());
    }

    #[test]
    fn tls_cert_without_key_is_rejected() {
        // Clap's `requires` enforces the all-or-nothing client-mTLS pair so
        // that an operator who forgets `--tls-key` fails fast at flag-parse
        // time rather than at first connect.
        let result = Cli::try_parse_from([
            "kube-e2e-driver",
            "--mode=soak",
            "--endpoints=a:5051",
            "--tls-ca=/etc/tsoracle/tls/ca.crt",
            "--tls-cert=/etc/tsoracle/tls/tls.crt",
        ]);
        assert!(result.is_err(), "missing --tls-key should fail parse");
    }

    #[test]
    fn build_tls_config_returns_none_when_no_flags() {
        let cfg = build_tls_config(None, None, None).expect("plaintext path");
        assert!(cfg.is_none());
    }

    #[test]
    fn build_tls_config_rejects_cert_without_ca() {
        // Defense in depth: clap blocks this via `requires`, but a programmatic
        // caller could still feed cert+key with no CA; bail rather than silently
        // build a no-trust-root identity-only config.
        let dir = std::env::temp_dir();
        let cert = dir.join("nonexistent.crt");
        let key = dir.join("nonexistent.key");
        let err = build_tls_config(None, Some(&cert), Some(&key)).unwrap_err();
        assert!(
            err.to_string().contains("--tls-ca"),
            "expected --tls-ca message, got: {err}"
        );
    }

    #[test]
    fn get_seq_probe_mode_parses() {
        let cli = Cli::parse_from([
            "kube-e2e-driver",
            "--mode=get-seq-probe",
            "--endpoints=a:5051,b:5051,c:5051",
            "--seq-key=orders",
            "--seq-expect=failed-precondition",
        ]);
        assert_eq!(cli.mode, Mode::GetSeqProbe);
        assert_eq!(cli.seq_key, "orders");
        assert_eq!(cli.seq_expect, SeqExpect::FailedPrecondition);
    }
}
