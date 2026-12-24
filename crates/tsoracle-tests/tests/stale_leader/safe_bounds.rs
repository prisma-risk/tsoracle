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

//! The two safe bounds while the leadership changes. A reading must come from one state of the
//! server: the epoch, the window and the lease table of the same leadership.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tsoracle_core::Epoch;
use tsoracle_server::ServingState;
use tsoracle_server::test_fakes::MockClock;

use crate::answers::{Client, assert_refused};
use crate::cluster::{Cluster, acquire_lease};
use crate::control_plane::{Reading, safe_frontier, safe_point};
use crate::controls::ControlSet;
use crate::failover::Failover;
use crate::single_server::SingleServer;

const LEADERSHIPS: u128 = 3_000;
const READERS: usize = 16;

/// How to read one of the two bounds.
#[derive(Clone, Copy, Debug)]
enum Bound {
    SafePoint,
    Frontier,
}

impl Bound {
    /// The reading of a node, or `None` when it does not serve: such a node refuses, or it answers
    /// with the value that promises nothing.
    async fn read(self, client: &mut Client) -> Option<Reading> {
        let outcome = match self {
            Self::SafePoint => safe_point(client).await,
            Self::Frontier => safe_frontier(client).await,
        };
        match outcome {
            Ok(reading) if reading.epoch == (0, 0) => {
                assert_eq!(reading.physical_ms, 0, "a bound without an epoch");
                None
            }
            Ok(reading) => Some(reading),
            Err(status) => {
                assert_refused("a safe bound", &status);
                None
            }
        }
    }
}

/// Read `bound` with many tasks until `stop` is set. Returns the readings and the number of calls
/// that met a node which does not serve.
async fn read_all(
    bound: Bound,
    client: Client,
    stop: watch::Receiver<bool>,
) -> (Vec<Reading>, u64) {
    let mut readers = JoinSet::new();
    for _ in 0..READERS {
        let (mut client, stop) = (client.clone(), stop.clone());
        readers.spawn(async move {
            let (mut readings, mut without) = (Vec::new(), 0);
            while !*stop.borrow() {
                match bound.read(&mut client).await {
                    Some(reading) => readings.push(reading),
                    None => without += 1,
                }
                tokio::task::yield_now().await;
            }
            (readings, without)
        });
    }
    let mut all = (Vec::new(), 0);
    for (readings, without) in readers.join_all().await {
        all.0.extend(readings);
        all.1 += without;
    }
    all
}

/// Tasks on many threads read both bounds while the leadership ends and starts again. The clock
/// stands still and no caller takes timestamps, so each leadership has one window, which is above
/// the window of the one before it. A reading that mixes two leaderships has a value that its epoch
/// never had.
///
/// The live lease holds the frontier below each window. A frontier above the lease thus comes from
/// a lease table that a step-down cleared, or that the new leadership did not fill yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn safe_bounds_do_not_mix_two_leaderships() {
    let server = SingleServer::start_with(Arc::new(MockClock::new(1_000_000))).await;
    let lease = acquire_lease(
        &mut server.client.clone(),
        "holder",
        Duration::from_secs(10),
    )
    .await
    .expect("the leader grants a lease");
    let mut epoch = 1;
    while server.leadership.current_high_water() <= lease.ts_upper_bound {
        epoch += 1;
        server.lead(epoch).await;
        let high_water = server.leadership.current_high_water();
        assert!(epoch < 100, "the window stays at {high_water}");
    }

    let stop = watch::Sender::new(false);
    let points = tokio::spawn(read_all(
        Bound::SafePoint,
        server.client.clone(),
        stop.subscribe(),
    ));
    let frontiers = tokio::spawn(read_all(
        Bound::Frontier,
        server.client.clone(),
        stop.subscribe(),
    ));
    let mut serving = server.serving.clone();
    for epoch in epoch + 1..=epoch + LEADERSHIPS {
        // A leadership ends by an event of its own, or by the start of the next one.
        if epoch % 2 == 0 {
            server.leadership.become_follower(None);
            serving
                .wait_for(|state| !matches!(state, ServingState::Serving))
                .await
                .expect("the server runs");
        }
        let before = server.leadership.current_high_water();
        server.leadership.become_leader(Epoch(epoch));
        while server.leadership.current_high_water() == before {
            tokio::task::yield_now().await;
        }
        serving
            .wait_for(|state| matches!(state, ServingState::Serving))
            .await
            .expect("the server runs");
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
    }
    stop.send_replace(true);
    let (points, no_point) = points.await.expect("no reader panics");
    let (frontiers, no_frontier) = frontiers.await.expect("no reader panics");

    let mut point_of = BTreeMap::new();
    for reading in &points {
        let point = *point_of.entry(reading.epoch).or_insert(reading.physical_ms);
        assert_eq!(
            point, reading.physical_ms,
            "two safe points in one epoch: {reading:?}"
        );
    }
    let in_order: Vec<_> = point_of.values().collect();
    assert!(
        in_order.windows(2).all(|pair| pair[0] < pair[1]),
        "a later epoch has a safe point that is not higher"
    );
    let wrong: Vec<_> = frontiers
        .iter()
        .filter(|reading| reading.physical_ms != lease.ts_upper_bound)
        .collect();
    println!(
        "{} safe points in {} epochs, {} frontiers, {no_point} and {no_frontier} calls to a node \
         that does not serve",
        points.len(),
        point_of.len(),
        frontiers.len()
    );
    assert!(
        wrong.is_empty(),
        "{} frontiers are not at the live lease {}, the first is {:?}",
        wrong.len(),
        lease.ts_upper_bound,
        wrong[0]
    );
    assert!(point_of.len() > 100 && frontiers.len() > 1_000);
    assert!(no_point > 0 && no_frontier > 0);
}

/// Read one bound from all nodes, one node after another. Each call starts after the one before it
/// ended, so a lower value goes back. Ends when the lead went from the first leader to a peer and
/// back again.
async fn read_in_turn(bound: Bound, mut clients: Vec<(u64, Client)>, first: u64) {
    let mut newest = (0, 0);
    let mut leaders = vec![first];
    let limit = Instant::now() + Duration::from_secs(60);
    while leaders.len() < 3 || leaders.last() != Some(&first) {
        assert!(Instant::now() < limit, "{bound:?}: only {leaders:?} led");
        for (id, client) in &mut clients {
            let Some(reading) = bound.read(client).await else {
                continue;
            };
            assert!(
                reading.physical_ms >= newest.1,
                "{bound:?}: node {id} answered {reading:?} after node {} answered {}",
                newest.0,
                newest.1
            );
            newest = (*id, reading.physical_ms);
            if leaders.last() != Some(id) {
                leaders.push(*id);
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The lead goes to a peer and back while readers ask all nodes. The lost leader is asked too.
async fn bounds_across_nodes<F: Failover>() {
    let controls = ControlSet::default();
    let cluster = F::start(&controls).await;
    let first = cluster.leader().await;

    let mut readers = JoinSet::new();
    for bound in [Bound::SafePoint, Bound::Frontier] {
        // One order asks the first leader directly after its peers, the other one directly before.
        for order in [[1, 2, 3], [3, 2, 1]] {
            let clients = order.map(|id| (id, cluster.client(id))).to_vec();
            readers.spawn(read_in_turn(bound, clients, first));
        }
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let second = cluster.depose(first).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    cluster.elect(first, second).await;
    readers.join_all().await;
}

#[tokio::test(start_paused = true)]
async fn openraft_safe_bounds_do_not_go_back_across_nodes() {
    bounds_across_nodes::<Cluster>().await;
}
