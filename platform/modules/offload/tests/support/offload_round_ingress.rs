use std::{collections::BTreeMap, sync::Arc};

use serde_json::Value;

use crate::offload_auction_codec::Phase;
use crate::offload_auction_state::{AuctionEpoch, AuctionState, FunctionVersion, SellerPrices};
use crate::offload_round_inbox::{Receipt, RoundEpoch, RoundInbox};
use crate::offload_solver::{Function, LocalProblem, LocalReplicaSolver, Model, SolveLimits};

const START: i128 = 1_791_108_000_123_456_789;
const END: i128 = START + 5_000_000_000;

#[test]
fn delivers_one_validated_bid_from_wire_to_replica_solver() {
    let (_, fixture) =
        include_str!("../../../../../tools/java-oracles/one-shot-auction-codec/results.tsv")
            .lines()
            .find_map(|line| line.split_once('\t').filter(|(label, _)| *label == "bid"))
            .unwrap();
    let mut input: Value = serde_json::from_str(fixture).unwrap();
    input["round"] = 0.into();
    input["messages"][0]["envelope"]["round"] = 0.into();
    input["messages"][0]["bid"]["quantity"] = 0.into();
    input["messages"][0]["bid"]["memoryOnly"] = true.into();
    let data = serde_json::to_vec(&input).unwrap();
    let peers = Arc::new(BTreeMap::from([("edge-a".into(), "a-run".into())]));
    let mut inbox = RoundInbox::new(
        RoundEpoch {
            epoch: 42,
            starts_at: START,
            ends_at: END,
            quantum: 0.001,
            session: None,
            max_rounds: 4,
            deadline: 100,
        },
        Arc::clone(&peers),
        4,
    )
    .unwrap();
    for _ in 0..2 {
        assert_eq!(inbox.receive("edge-a", &data, 10, true), Receipt::Accepted);
    }
    let mut delivered = inbox.take_phase(Phase::Bids);
    assert_eq!(delivered.len(), 1);
    let batch = delivered.pop().unwrap();
    let problem = LocalProblem {
        model: Model::Lsp,
        memory_capacity_mib: 256,
        functions: vec![Function {
            id: "f".into(),
            load: 0.0,
            demand_seconds: 1.0,
            utilization: 1.0,
            memory_mib: 128,
            alpha: 1.0,
            delta: 0.9,
            gamma: 0.1,
            price: 0.0,
            fixed_local: 0.0,
            fixed_offload: 0.0,
            inbound: 0.0,
        }],
    };
    let solver = LocalReplicaSolver::new(|| 0);
    let limits = SolveLimits::new(1_000, 10_000, i64::MAX).unwrap();
    let initial = solver.solve(&problem, &limits);
    let mut auction = AuctionState::open(
        AuctionEpoch {
            node: "edge-b".into(),
            incarnation: "b-run".into(),
            epoch: 42,
            start: START,
            end: END,
            revision: 1,
        },
        peers,
        problem,
        vec![FunctionVersion {
            version: "image-v1".into(),
            generation: 9,
        }],
        &initial,
    )
    .unwrap();
    assert_eq!(batch.apply_round(&mut auction), 1);
    assert!(
        auction
            .close_round(&solver, &limits, SellerPrices::new(0.0, 0.0).unwrap())
            .unwrap()
            .is_empty()
    );
    assert_eq!(auction.local_offers()[0].quantity, 2);
}
