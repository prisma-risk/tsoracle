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

//! Errors returned by [`ConsensusDriver`](crate::ConsensusDriver) operations.

use tsoracle_core::Epoch;

/// Errors returned by `ConsensusDriver` operations.
///
/// Driver implementations classify their internal failures into one of
/// `TransientDriver` or `PermanentDriver`. The server uses that classification
/// directly to pick a gRPC status code. The `LeaderHint` trailer names the leader
/// when the server knows it:
///
/// | Variant              | gRPC code            | Client expectation         |
/// |----------------------|----------------------|----------------------------|
/// | `NotLeader`          | `FAILED_PRECONDITION` + `LeaderHint` | Retry against the new leader |
/// | `Fenced`             | `FAILED_PRECONDITION` + `LeaderHint` | Retry against the new leader |
/// | `TransientDriver`    | `UNAVAILABLE`        | Safe to retry              |
/// | `PermanentDriver`    | `INTERNAL`           | Do NOT silently retry      |
/// | `AdvanceOutOfRange`  | `INTERNAL`           | Do NOT silently retry      |
#[derive(Debug, thiserror::Error)]
pub enum ConsensusError {
    #[error("not leader (current epoch: {observed:?})")]
    NotLeader { observed: Option<Epoch> },
    #[error("epoch fenced: expected {expected:?}, current {current:?}")]
    Fenced { expected: Epoch, current: Epoch },
    /// A driver-level failure the caller MAY retry. Use for errors that are
    /// reasonably expected to clear on their own: storage I/O hiccup, peer
    /// transport flap, transient quorum loss.
    #[error("transient driver error: {0}")]
    TransientDriver(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A driver-level failure the caller MUST NOT silently retry. Use for
    /// persistent local fault: read-only filesystem, corruption, gone
    /// storage device, bad driver implementation, invariant violation.
    #[error("permanent driver error: {0}")]
    PermanentDriver(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// A high-water advance whose `physical_ms` value exceeds the 46-bit
    /// timestamp layout's cap. Carries the offending value structurally so
    /// the server can format and route it without downcasting through
    /// `Box<dyn Error>`. Semantically permanent (a saturated or misconfigured
    /// clock), so the server surfaces it as `INTERNAL` rather than retrying.
    /// See [`reject_out_of_range_advance`] for the propose-time guard.
    ///
    /// [`reject_out_of_range_advance`]: crate::reject_out_of_range_advance
    #[error("high-water advance {0} exceeds the 46-bit physical_ms maximum")]
    AdvanceOutOfRange(u64),
    #[error("dense sequences are not supported by this driver")]
    DenseUnsupported,
    #[error("dense key-cardinality cap {cap} reached")]
    SeqKeyCardinalityExceeded { cap: u64 },
    #[error("dense counter overflow for the requested key")]
    SeqOverflow,
    #[error(
        "dense sequences require write version {required} but the cluster is at {active}; activate the format first"
    )]
    DenseNotActivated { required: u8, active: u8 },
    #[error(
        "dense batch sequences require write version {required} but the cluster is at {active}; activate the format first"
    )]
    DenseBatchNotActivated { required: u8, active: u8 },
    #[error("leases are not supported by this driver")]
    LeasesUnsupported,
    /// The driver persists leases, but the cluster has not yet activated the write version that carries them. Like the dense activation variants, this is an operator action (activate the format), not a transient fault.
    #[error(
        "leases require write version {required} but the cluster is at {active}; activate the format first"
    )]
    LeasesNotActivated { required: u8, active: u8 },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consensus_error_display_text() {
        let not_leader = ConsensusError::NotLeader {
            observed: Some(Epoch(3)),
        };
        assert!(not_leader.to_string().contains("not leader"));

        let fenced = ConsensusError::Fenced {
            expected: Epoch(2),
            current: Epoch(5),
        };
        let fenced_text = fenced.to_string();
        assert!(fenced_text.contains("fenced"));
        assert!(fenced_text.contains('2'));
        assert!(fenced_text.contains('5'));

        let transient = ConsensusError::TransientDriver(Box::new(std::io::Error::other("flap")));
        assert!(transient.to_string().contains("transient"));
        assert!(transient.to_string().contains("flap"));

        let permanent = ConsensusError::PermanentDriver(Box::new(std::io::Error::other("corrupt")));
        assert!(permanent.to_string().contains("permanent"));
        assert!(permanent.to_string().contains("corrupt"));

        let out_of_range = ConsensusError::AdvanceOutOfRange(tsoracle_core::PHYSICAL_MS_MAX + 1);
        let oor_text = out_of_range.to_string();
        assert!(oor_text.contains("high-water advance"));
        assert!(oor_text.contains("46-bit"));
        assert!(oor_text.contains(&(tsoracle_core::PHYSICAL_MS_MAX + 1).to_string()));
    }
}
