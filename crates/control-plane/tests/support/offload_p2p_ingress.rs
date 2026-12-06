use std::{collections::BTreeMap, time::Duration};

use serde_json::Value;
use tokio::{sync::mpsc, task::yield_now, time::timeout};

use crate::{
    offload_p2p_ingress::{AuctionIngress, TOPIC},
    offload_round_inbox::{EpochTopic, RoundEpoch, RoundInbox},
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
        Some(ApplicationResponder::new(
            [
                EpochTopic::Auction,
                EpochTopic::LegacyAuction,
                EpochTopic::LegacyReadiness,
            ]
            .map(|topic| {
                ingress.route_for(
                    topic,
                    |member| member.id == "edge-a",
                    Duration::from_secs(2),
                )
            })
            .into(),
        )),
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
    assert_eq!(accepted.topic, EpochTopic::Auction);
    assert_eq!(accepted.sender, "edge-a");
    assert_eq!(accepted.bytes.as_ref(), bytes);
    let receipt = inbox.receive(&accepted.sender, &accepted.bytes, 10, true);
    accepted.reply.send(receipt).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), [1]);

    for topic in [EpochTopic::LegacyAuction, EpochTopic::LegacyReadiness] {
        let request = client.request(
            "edge-b",
            topic.wire(),
            bytes.clone(),
            Duration::from_secs(2),
        );
        let check_topic = async {
            let incoming = inbound.recv().await.unwrap();
            assert_eq!(incoming.topic, topic);
            assert_eq!(incoming.sender, "edge-a");
            incoming
                .reply
                .send(crate::offload_round_inbox::Receipt::Rejected)
                .unwrap();
        };
        let (reply, ()) = tokio::join!(request, check_topic);
        assert_eq!(reply.unwrap(), [0]);
    }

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

#[tokio::test]
async fn v2_ready_ack_can_commit_the_seller_without_confirming_the_buyer() {
    use crate::{
        offload_auction_codec::Phase,
        offload_auction_state::{Assignment, RoundEnvelope},
        offload_p2p_ingress::READY_TOPIC,
        offload_readiness::Readiness,
        offload_round_inbox::Receipt,
    };

    let bind = "127.0.0.1:0".parse().unwrap();
    let buyer_ingress = AuctionIngress::new();
    let seller_ingress = AuctionIngress::new();
    let hold_limit = Duration::from_millis(120);
    let buyer = MembershipService::start_with_host(
        bind,
        member("buyer"),
        vec![],
        8,
        None,
        Some(ApplicationResponder::new(vec![
            buyer_ingress.readiness_route(|member| member.id == "seller", hold_limit),
        ])),
    )
    .await
    .unwrap();
    let seller = MembershipService::start_with_host(
        bind,
        member("seller"),
        vec![buyer.address().to_string()],
        8,
        None,
        Some(ApplicationResponder::new(vec![
            seller_ingress.readiness_route(|member| member.id == "buyer", hold_limit),
        ])),
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(8), async {
        let _ = buyer
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "seller"))
            .await
            .unwrap();
        let _ = seller
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "buyer"))
            .await
            .unwrap();
    })
    .await
    .expect("readiness peers joined each other");

    let (to_buyer, mut buyer_inbox) = mpsc::channel(1);
    let (to_seller, mut seller_inbox) = mpsc::channel(1);
    buyer_ingress.publish(Some(to_buyer));
    seller_ingress.publish(Some(to_seller));
    let buyer_client = buyer.application_client();
    let seller_client = seller.application_client();
    let request_limit = Duration::from_millis(400);
    for lose_receipt in [false, true] {
        let grant = Assignment {
            id: "assignment".into(),
            buyer: "buyer".into(),
            buyer_incarnation: "b-run".into(),
            seller: "seller".into(),
            seller_incarnation: "s-run".into(),
            function: "f".into(),
            version: "image".into(),
            seller_generation: 3,
            buyer_generation: 9,
            epoch: 42,
            quantity: 4,
            ready: false,
        };
        let build = |sender: &str, incarnation: &str, peer: &str, peer_run: &str| {
            Readiness::new(
                RoundEnvelope {
                    sender: sender.into(),
                    incarnation: incarnation.into(),
                    target: String::new(),
                    epoch: 42,
                    round: 2,
                    message: "ready".into(),
                    revision: 7,
                    start: 0,
                    end: 100,
                },
                RoundEpoch {
                    epoch: 42,
                    starts_at: 0,
                    ends_at: 100,
                    quantum: 0.001,
                    session: Some("session".into()),
                    max_rounds: 3,
                    deadline: 100,
                },
                BTreeMap::from([(peer.into(), peer_run.into())]).into(),
                vec![grant.clone()],
            )
        };
        let mut buying = build("buyer", "b-run", "seller", "s-run");
        let mut selling = build("seller", "s-run", "buyer", "b-run");
        assert!(selling.install_local(&BTreeMap::from([(grant.id.clone(), 4)])));
        let ready = selling.request("buyer", Phase::Ready).unwrap().unwrap();
        let (receipt, ()) = tokio::join!(
            seller_client.request("buyer", READY_TOPIC, ready, request_limit),
            async {
                let ready = timeout(request_limit, buyer_inbox.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let decision =
                    buying.receive(&ready.sender, &ready.bytes, 10, true, |name, generation| {
                        name == "f" && generation == 9
                    });
                assert_eq!(decision, Receipt::Accepted);
                ready.reply.send(decision).unwrap();
            }
        );
        assert_eq!(receipt.unwrap(), [1]);
        assert!(buying.has_unconfirmed_outbound());

        let acknowledgement = buying.request("seller", Phase::ReadyAck).unwrap().unwrap();
        let (receipt, held) = tokio::join!(
            buyer_client.request(
                "seller",
                READY_TOPIC,
                acknowledgement.clone(),
                request_limit
            ),
            async {
                let ack = timeout(request_limit, seller_inbox.recv())
                    .await
                    .unwrap()
                    .unwrap();
                let decision =
                    selling.receive(&ack.sender, &ack.bytes, 11, true, |name, generation| {
                        name == "f" && generation == 3
                    });
                assert_eq!(decision, Receipt::Accepted);
                if lose_receipt {
                    Some(ack.reply)
                } else {
                    ack.reply.send(decision).unwrap();
                    None
                }
            }
        );
        assert_eq!(selling.committed().next().unwrap().quantity, 4);
        if lose_receipt {
            assert_eq!(receipt.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
            // The sending task dropped the deferred wait before producing a TCP receipt.
            assert!(held.unwrap().send(Receipt::Accepted).is_err());
            assert!(buying.has_unconfirmed_outbound());
            assert!(buying.committed().next().is_none());
        } else {
            assert!(buying.acknowledge(
                "seller",
                &acknowledgement,
                &receipt.unwrap(),
                12,
                true,
                |name, generation| name == "f" && generation == 9
            ));
            assert_eq!(buying.committed().next().unwrap().quantity, 4);
        }
    }

    buyer.close().await.unwrap();
    seller.close().await.unwrap();
}
