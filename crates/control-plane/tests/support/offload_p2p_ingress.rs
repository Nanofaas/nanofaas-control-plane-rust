use std::{collections::BTreeMap, time::Duration};

use serde_json::Value;
use tokio::{sync::mpsc, task::yield_now, time::timeout};

use crate::{
    offload_p2p_ingress::{AuctionIngress, TOPIC},
    offload_round_inbox::{RoundEpoch, RoundInbox},
    p2p_membership_service::{ApplicationResponder, MembershipService},
    p2p_membership_sync::Member,
};

fn member(id: &str) -> Member {
    Member {
        id: id.into(),
        address: String::new(),
        alias: None,
        namespace: "default".into(),
    }
}

#[tokio::test]
async fn v2_auction_receipts_cross_the_owned_p2p_services() {
    let bind = "127.0.0.1:0".parse().unwrap();
    let ingress = AuctionIngress::new();
    let receiver = MembershipService::start_with_host(
        bind,
        member("edge-b"),
        vec![],
        8,
        None,
        Some(ApplicationResponder::new(vec![ingress.route(
            |member| member.id == "edge-a",
            Duration::from_secs(2),
        )])),
    )
    .await
    .unwrap();
    let sender = MembershipService::start(
        bind,
        member("edge-a"),
        vec![receiver.address().to_string()],
        8,
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(8), async {
        let _ = sender
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "edge-b"))
            .await
            .unwrap();
        let _ = receiver
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "edge-a"))
            .await
            .unwrap();
    })
    .await
    .expect("both services admitted each other");

    let java = include_str!("../../../../tools/java-oracles/one-shot-auction-codec/results.tsv");
    let row = java
        .lines()
        .find_map(|line| line.strip_prefix("logical\t"))
        .unwrap();
    let mut fixture: Value = serde_json::from_str(row).unwrap();
    fixture["batch"]["round"] = 0.into();
    for message in fixture["batch"]["messages"].as_array_mut().unwrap() {
        message["envelope"]["round"] = 0.into();
    }
    let bytes = serde_json::to_vec(&fixture).unwrap();
    let client = sender.application_client();
    assert_eq!(
        client
            .request("edge-b", TOPIC, bytes.clone(), Duration::from_secs(2))
            .await
            .unwrap(),
        [0],
    );

    let start = 1_791_108_000_123_456_789;
    let mut inbox = RoundInbox::new(
        RoundEpoch {
            epoch: 42,
            starts_at: start,
            ends_at: start + 5_000_000_000,
            quantum: 0.001,
            session: Some("session-a".into()),
            max_rounds: 4,
            deadline: 100,
        },
        BTreeMap::from([("edge-a".into(), "a-run".into())]).into(),
        4,
    )
    .unwrap();
    let (to_auction, mut inbound) = mpsc::channel(1);
    ingress.publish(Some(to_auction.clone()));
    let first = tokio::spawn({
        let client = client.clone();
        let bytes = bytes.clone();
        async move {
            client
                .request("edge-b", TOPIC, bytes, Duration::from_secs(3))
                .await
        }
    });
    timeout(Duration::from_secs(1), async {
        while to_auction.capacity() != 0 {
            yield_now().await;
        }
    })
    .await
    .expect("first request occupied the only inbox slot");

    assert_eq!(
        client
            .request("edge-b", TOPIC, bytes.clone(), Duration::from_secs(1))
            .await
            .unwrap(),
        [0],
    );
    let accepted = inbound.recv().await.unwrap();
    assert_eq!(accepted.sender, "edge-a");
    assert_eq!(accepted.bytes.as_ref(), bytes);
    let receipt = inbox.receive(&accepted.sender, &accepted.bytes, 10, true);
    accepted.reply.send(receipt).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), [1]);

    ingress.publish(None);
    assert_eq!(
        client
            .request("edge-b", TOPIC, bytes, Duration::from_secs(1))
            .await
            .unwrap(),
        [0],
    );
    sender.close().await.unwrap();
    receiver.close().await.unwrap();
}
