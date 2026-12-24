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

//! The dense sequence requests and the meaning of their error statuses. A dense
//! request is not repeatable, so an ambiguous failure after the send surfaces
//! as `SeqUncertain` and is never retried.

use tsoracle_core::Epoch;
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;
use tsoracle_proto::v1::{
    EpochWire, GetSeqBatchRequest, GetSeqBatchResponse, GetSeqRequest, GetSeqResponse,
    SeqRequestEntry,
};

use crate::arrival::ObservedChannel;
use crate::attempt::{Rejection, Request};
use crate::channel_pool::{LeaderHintLookup, decode_leader_hint};
use crate::error::ClientError;

/// One contiguous dense block returned to the caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeqBlock {
    pub start: u64,
    pub count: u32,
    pub epoch: u128,
}

/// Request for one block of `count` numbers of the sequence `key`.
#[derive(Debug)]
pub(crate) struct GetSeq<'a> {
    pub(crate) key: &'a str,
    pub(crate) count: u32,
}

/// Request for one block per entry, which the server commits all or none.
#[derive(Debug)]
pub(crate) struct GetSeqBatch<'a> {
    pub(crate) entries: &'a [(&'a str, u32)],
}

impl Request for GetSeq<'_> {
    type Response = GetSeqResponse;
    type Answer = SeqBlock;

    const IS_REPEATABLE: bool = false;

    async fn send(
        &self,
        client: &mut TsoServiceClient<ObservedChannel>,
    ) -> Result<tonic::Response<GetSeqResponse>, tonic::Status> {
        client
            .get_seq(GetSeqRequest {
                key: self.key.to_owned(),
                count: self.count,
            })
            .await
    }

    /// A success means that the server committed an advance. A response that
    /// does not describe the requested block, or that has no epoch, is a
    /// protocol violation, and the client cannot tell which block it owns.
    fn decode(&self, response: GetSeqResponse) -> Result<(SeqBlock, u128), ClientError> {
        let epoch = required_epoch(response.epoch)?;
        if response.key != self.key || response.count != self.count {
            return Err(ClientError::SeqUncertain);
        }
        let block = SeqBlock {
            start: response.start,
            count: response.count,
            epoch,
        };
        Ok((block, epoch))
    }

    fn rejection(status: &tonic::Status) -> Rejection {
        dense_rejection(status)
    }
}

impl Request for GetSeqBatch<'_> {
    type Response = GetSeqBatchResponse;
    type Answer = Vec<SeqBlock>;

    const IS_REPEATABLE: bool = false;

    async fn send(
        &self,
        client: &mut TsoServiceClient<ObservedChannel>,
    ) -> Result<tonic::Response<GetSeqBatchResponse>, tonic::Status> {
        let entries = self
            .entries
            .iter()
            .map(|(key, count)| SeqRequestEntry {
                key: (*key).to_owned(),
                count: *count,
            })
            .collect();
        client.get_seq_batch(GetSeqBatchRequest { entries }).await
    }

    /// The grants map to the entries by position, so each mismatch makes the
    /// whole batch useless. See [`GetSeq::decode`].
    fn decode(&self, response: GetSeqBatchResponse) -> Result<(Vec<SeqBlock>, u128), ClientError> {
        let epoch = required_epoch(response.epoch)?;
        if response.grants.len() != self.entries.len() {
            return Err(ClientError::SeqUncertain);
        }
        let mut blocks = Vec::with_capacity(response.grants.len());
        for ((key, count), grant) in self.entries.iter().zip(&response.grants) {
            if grant.key != *key || grant.count != *count {
                return Err(ClientError::SeqUncertain);
            }
            blocks.push(SeqBlock {
                start: grant.start,
                count: grant.count,
                epoch,
            });
        }
        Ok((blocks, epoch))
    }

    fn rejection(status: &tonic::Status) -> Rejection {
        dense_rejection(status)
    }
}

fn required_epoch(epoch: Option<EpochWire>) -> Result<u128, ClientError> {
    epoch
        .map(|epoch| Epoch::from_wire(epoch.hi, epoch.lo).0)
        .ok_or(ClientError::SeqUncertain)
}

/// What an error status of a server says about a dense request.
///
/// The default is **fail-uncertain**: only a status that proves that the server
/// did not commit is definitive. The server can only emit an `INTERNAL` after
/// attempting the durable fetch-add — the file driver maps a post-rename
/// directory-fsync failure to a permanent fault → `INTERNAL` — so the advance
/// may already be committed; treating it as retry-safe would let the caller
/// double-spend a block. Only these codes are pre-commit-certain by construction
/// (each is surfaced as [`ClientError::Rpc`], preserving the server's status and
/// message):
///   * `InvalidArgument` — request validation, before any state is touched
///     (e.g. an over-cap `count` the server rejects as `SeqCountTooLarge`).
///   * `ResourceExhausted` — the per-key cardinality cap is checked before the
///     durable write.
///   * `Unimplemented` — the driver has no dense support and never advances.
///   * `FailedPrecondition` — two rejections share this code, and both are
///     pre-commit. With a leader-hint trailer, the server does not lead. Without
///     one, the leader rejects the request (e.g. `SeqOverflow`). The timestamp
///     path has no such second meaning, so there an absent trailer is an
///     election.
///
/// The caller first checks that the status arrived from a server, see
/// [`crate::arrival`]. The client library can use these codes for a broken
/// connection or an answer that it cannot read, and such a status proves nothing
/// about the server.
fn dense_rejection(status: &tonic::Status) -> Rejection {
    use tonic::Code;
    match status.code() {
        Code::FailedPrecondition => match decode_leader_hint(status) {
            LeaderHintLookup::Absent => Rejection::Final,
            LeaderHintLookup::Decoded(_) | LeaderHintLookup::Malformed => Rejection::DoesNotLead,
        },
        Code::InvalidArgument | Code::ResourceExhausted | Code::Unimplemented => Rejection::Final,
        _ => Rejection::Uncertain,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_is_uncertain() {
        let status = tonic::Status::unavailable("connection reset");
        assert_eq!(dense_rejection(&status), Rejection::Uncertain);
    }

    #[test]
    fn internal_is_uncertain() {
        // INTERNAL is the server's mapping for a permanent driver fault, which
        // the file driver can emit *after* the durable rename (a failed dir
        // fsync) — the advance may already be committed. It is therefore
        // ambiguous and MUST surface as Uncertain, never a definitive
        // (retry-safe) error, or the caller could double-spend a block.
        let status = tonic::Status::internal("permanent driver fault");
        assert_eq!(dense_rejection(&status), Rejection::Uncertain);
    }

    #[test]
    fn resource_exhausted_is_final() {
        // The cardinality cap is checked before any durable write, so
        // ResourceExhausted is pre-commit-certain.
        let status = tonic::Status::resource_exhausted("cardinality cap reached");
        assert_eq!(dense_rejection(&status), Rejection::Final);
    }

    #[test]
    fn unimplemented_is_final() {
        // UNIMPLEMENTED means the driver has no dense support and rejected the
        // request before any durable advance.
        let status = tonic::Status::unimplemented("dense sequences unsupported");
        assert_eq!(dense_rejection(&status), Rejection::Final);
    }

    #[test]
    fn failed_precondition_without_a_trailer_is_final() {
        let status = tonic::Status::failed_precondition("sequence overflow");
        assert_eq!(dense_rejection(&status), Rejection::Final);
    }
}
