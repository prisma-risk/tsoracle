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

//! What the client learns from an answer, and from an answer that does not come: which result is
//! the word of a server, which one is the loss of a connection, and what each says about the leader
//! and about a written block. The clock is the clock of the simulation.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod answer_table;
mod control_plane;
mod driver_writes;
mod final_answers;
mod leader_belief;
mod lost_answers;
mod meeting;
mod peers;
mod pipe;
mod random_losses;
mod refusing_proxy;
mod request_limit;
mod script;
