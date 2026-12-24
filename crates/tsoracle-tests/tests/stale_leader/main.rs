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

//! Rules for a leader that lost its quorum, checked through the real server on each driver. After a
//! new leader answered, the old leader must refuse or answer with a value that is not older. The
//! `healthy` module holds the cases in which a leader must continue to answer.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod answers;
mod clients;
mod cluster;
mod control_plane;
mod controls;
mod drain;
mod election;
mod embedder;
mod endpoint_switch;
mod failover;
mod healthy;
mod history;
mod load;
mod order_property;
mod partition;
mod regained;
mod restart;
mod rolling_update;
mod safe_bounds;
mod shutdown;
mod single_server;
mod transfer;
mod waits;
