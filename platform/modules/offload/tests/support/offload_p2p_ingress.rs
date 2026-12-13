use std::{collections::BTreeMap, time::Duration};

use serde_json::Value;
use tokio::{sync::mpsc, task::yield_now, time::timeout};

use crate::{
    offload_p2p_ingress::AuctionIngress,
    offload_round_inbox::{EpochTopic, RoundEpoch, RoundInbox},
    offload_runtime::auction_route,
    p2p_membership_service::{ApplicationResponder, MembershipService},
    p2p_membership_sync::Member,
};

const TOPIC: &str = EpochTopic::Auction.wire();
const READY_TOPIC: &str = EpochTopic::Readiness.wire();

fn member(id: &str) -> Member {
    Member {
        id: id.into(),
        address: String::new(),
        alias: None,
        namespace: "default".into(),
    }
}

#[cfg(all(feature = "forecasting", offload_profiles))]
#[tokio::test]
async fn offload_three_live_membership_services_finalize_a_v1_auction() {
    let runs = run_live_v1_auction(3, [1.0; 3], ['d'; 3]).await;
    let grants = &runs[0];
    assert_eq!(grants.len(), 2);
    assert_ne!(grants[0].id, grants[1].id);
    for (seller, generation) in [("b", 7), ("c", 9)] {
        let grant = grants.iter().find(|grant| grant.seller == seller).unwrap();
        assert_eq!(
            (
                grant.buyer.as_str(),
                grant.buyer_generation,
                grant.seller_generation
            ),
            ("a", 3, generation)
        );
        assert_eq!(grant.quantity, 2);
        assert!(runs[if seller == "b" { 1 } else { 2 }].contains(grant));
    }
}

#[cfg(all(feature = "forecasting", offload_profiles))]
#[tokio::test]
async fn offload_live_peers_trade_with_distinct_local_demands_and_profile_hashes() {
    let runs = run_live_v1_auction(2, [1.5, 0.5, 1.0], ['d', 'e', 'd']).await;
    let [grant] = runs[0].as_slice() else {
        panic!("one grant expected across the two live peers");
    };
    assert_eq!((grant.buyer.as_str(), grant.seller.as_str()), ("a", "b"));
    assert_eq!((grant.buyer_generation, grant.seller_generation), (3, 7));
    assert!(grant.quantity > 0);
    assert_eq!(runs[1], vec![grant.clone()]);
}

#[cfg(all(feature = "forecasting", offload_profiles))]
async fn run_live_v1_auction(
    count: usize,
    demands: [f64; 3],
    profile_hashes: [char; 3],
) -> Vec<Vec<crate::offload_auction_state::Assignment>> {
    use crate::{
        execution_runtime_api::FunctionGeneration,
        offload_auction_codec::Phase,
        offload_auction_state::RoundStatus,
        offload_configured_epoch::ConfiguredEpoch,
        offload_coordinator::Progress,
        offload_epoch_input::{ForecastProvider, PreparedEpoch, PreparedFunctionIdentity},
        offload_settings::{OneShotSettings, Snapshot},
        offload_solver::{Function, LocalProblem, Model},
    };
    use jiff::{SignedDuration, Timestamp};
    use std::{collections::BTreeSet, sync::Arc};
    use tokio::{sync::Barrier, time::Instant};

    let bind = "127.0.0.1:0".parse().unwrap();
    let ids = &["a", "b", "c"][..count];
    let mut services: Vec<MembershipService> = Vec::new();
    let mut ingresses = Vec::new();
    let request_limit = Duration::from_secs(2);
    for &id in ids {
        let ingress = AuctionIngress::new();
        let seeds = services
            .first()
            .map(|seed| vec![seed.address().to_string()])
            .unwrap_or_default();
        let selected = ids
            .iter()
            .copied()
            .filter(|&peer| peer != id)
            .collect::<BTreeSet<_>>();
        let service = MembershipService::start_with_host(
            bind,
            member(id),
            seeds,
            8,
            None,
            Some(ApplicationResponder::new(vec![auction_route(
                ingress.replies(),
                EpochTopic::LegacyAuction,
                move |peer| selected.contains(peer.id.as_str()),
                request_limit,
            )])),
        )
        .await
        .unwrap();
        services.push(service);
        ingresses.push(ingress);
    }

    timeout(Duration::from_secs(10), async {
        for (&id, service) in ids.iter().zip(&services) {
            let expected = ids
                .iter()
                .copied()
                .filter(|&peer| peer != id)
                .collect::<BTreeSet<_>>();
            let _ = service
                .subscribe()
                .wait_for(|peers| {
                    peers
                        .iter()
                        .filter(|peer| peer.id != id)
                        .map(|peer| peer.id.as_str())
                        .collect::<BTreeSet<_>>()
                        == expected
                })
                .await
                .unwrap();
        }
    })
    .await
    .expect("each live service discovers all other test nodes");

    let utc = Timestamp::now();
    let start = utc.checked_add(SignedDuration::from_secs(10)).unwrap();
    let end = start.checked_add(SignedDuration::from_secs(300)).unwrap();
    let began = Instant::now();
    let ready = Barrier::new(count);
    let auctions = ids
        .iter()
        .zip(services.iter().zip(&ingresses))
        .enumerate()
        .map(|(index, (&id, (service, ingress)))| {
            let ready = &ready;
            async move {
                let mut settings = OneShotSettings::decode(include_bytes!(
                    "../../../../../tools/java-oracles/one-shot-settings/workflow-test-config.json"
                ))
                .unwrap();
                settings.anchor = start;
                settings.negotiation.max_rounds = 10;
                settings.negotiation.auction_budget = SignedDuration::from_secs(3);
                settings.negotiation.peer_timeout = SignedDuration::from_millis(200);
                settings.negotiation.parallelism = 2;
                settings.memory_capacity_mib = 2;
                let generation = [3, 7, 9][index];
                let function = settings.functions.get_mut("f").unwrap();
                function.generation = generation;
                let image_digest = function.image_digest.clone();
                let snapshot = Arc::new(Snapshot {
                    revision: 1,
                    settings,
                });
                let load = if id == "a" { 7.0 } else { 0.0 };
                let input = PreparedEpoch {
                    configuration_revision: snapshot.revision,
                    forecast_node: id.into(),
                    forecast_labels: (start.as_nanosecond(), end.as_nanosecond()),
                    profile_revision: 1,
                    profile_hash: format!(
                        "sha256:{}",
                        profile_hashes[index].to_string().repeat(64)
                    ),
                    forecast_provider: ForecastProvider::Oracle,
                    oracle_revision: Some(1),
                    local_fallback: false,
                    identities: vec![PreparedFunctionIdentity {
                        generation: FunctionGeneration::new("f", generation as u64).unwrap(),
                        image_digest,
                        forecast_rate: load,
                    }],
                    problem: LocalProblem {
                        model: Model::Lsp,
                        memory_capacity_mib: 2,
                        functions: vec![Function {
                            id: "f".into(),
                            load,
                            demand_seconds: demands[index],
                            utilization: 1.0,
                            memory_mib: 1,
                            alpha: 1.0,
                            delta: 0.9,
                            gamma: 0.1,
                            price: 0.0,
                            fixed_local: 0.0,
                            fixed_offload: 0.0,
                            inbound: 0.0,
                        }],
                    },
                };
                let peers = Arc::new(
                    ids.iter()
                        .copied()
                        .filter(|&peer| peer != id)
                        .map(|peer| (peer.to_owned(), format!("{peer}-run")))
                        .collect::<BTreeMap<_, _>>(),
                );
                let mut auction = ConfiguredEpoch::begin_v1(
                    input,
                    &snapshot,
                    1,
                    format!("{id}-run"),
                    Arc::clone(&peers),
                    began,
                    (utc, began),
                )
                .unwrap();
                let (sender, mut inbox) = auction.inbound_channel();
                ingress.publish(Some(sender));
                ready.wait().await;
                let client = service.application_client();
                let send = |peer: String, bytes: Arc<[u8]>| {
                    let client = client.clone();
                    async move {
                        client
                            .request(
                                &peer,
                                EpochTopic::LegacyAuction.wire(),
                                bytes.to_vec(),
                                request_limit,
                            )
                            .await
                            .ok()
                    }
                };
                let discovered = service.subscribe();
                let current = || {
                    let members = discovered.borrow();
                    let mut remote = members.iter().filter(|peer| peer.id != id);
                    remote.clone().count() == peers.len()
                        && remote.all(|peer| peers.contains_key(&peer.id))
                };
                let outcome = auction.drive(&mut inbox, &send, current, |_| {}).await;
                ingress.publish(None);
                assert_eq!(outcome, Progress::Completed, "{id}");
                let (coordinator, _, _, _) = auction.into_v1_activation().unwrap();
                assert_eq!(coordinator.position(), (9, Phase::Check), "{id}");
                assert_eq!(
                    coordinator.auction().status(),
                    RoundStatus::Finalized,
                    "{id}"
                );
                let grants = coordinator.auction().assignments();
                for grant in grants {
                    assert_eq!(grant.epoch, 1);
                    assert_eq!(grant.version, snapshot.settings.functions["f"].image_digest);
                }
                grants.to_vec()
            }
        });
    let results = timeout(
        Duration::from_secs(5),
        futures_util::future::join_all(auctions),
    )
    .await
    .expect("real peer services complete the V1 auction");
    for service in services.into_iter().rev() {
        service.close().await.unwrap();
    }
    results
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
                auction_route(
                    ingress.replies(),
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

    let java = include_str!("../../../../../tools/java-oracles/one-shot-auction-codec/results.tsv");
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
            .request("edge-b", TOPIC, bytes.clone(), Duration::from_secs(1))
            .await
            .unwrap(),
        [0],
    );
    assert!(matches!(
        inbound.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let (to_successor, mut successor) = mpsc::channel(1);
    ingress.publish(Some(to_successor));
    let request = client.request("edge-b", TOPIC, bytes.clone(), Duration::from_secs(2));
    let check_successor = async {
        let incoming = timeout(Duration::from_secs(2), successor.recv())
            .await
            .expect("the current owner should receive the auction request")
            .unwrap();
        assert_eq!(incoming.topic, EpochTopic::Auction);
        assert_eq!(incoming.sender, "edge-a");
        assert_eq!(incoming.bytes.as_ref(), bytes);
        incoming
            .reply
            .send(crate::offload_round_inbox::Receipt::Accepted)
            .unwrap();
    };
    let (reply, ()) = tokio::join!(request, check_successor);
    assert_eq!(reply.unwrap(), [1]);
    assert!(matches!(
        inbound.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    sender.close().await.unwrap();
    receiver.close().await.unwrap();
}

#[tokio::test]
async fn v2_ready_ack_can_commit_the_seller_without_confirming_the_buyer() {
    use crate::{
        offload_auction_codec::Phase,
        offload_auction_state::{Assignment, RoundEnvelope},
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
        Some(ApplicationResponder::new(vec![auction_route(
            buyer_ingress.replies(),
            EpochTopic::Readiness,
            |member| member.id == "seller",
            hold_limit,
        )])),
    )
    .await
    .unwrap();
    let seller = MembershipService::start_with_host(
        bind,
        member("seller"),
        vec![buyer.address().to_string()],
        8,
        None,
        Some(ApplicationResponder::new(vec![auction_route(
            seller_ingress.replies(),
            EpochTopic::Readiness,
            |member| member.id == "buyer",
            hold_limit,
        )])),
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
