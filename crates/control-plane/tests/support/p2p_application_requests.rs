use std::{
    io::ErrorKind,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{sync::Notify, time::timeout};

use crate::{
    p2p_api::ApplicationRoute,
    p2p_membership_service::{ApplicationResponder, MembershipService},
    p2p_membership_sync::Member,
};

fn member(id: &str) -> Member {
    Member {
        id: id.into(),
        alias: None,
        address: String::new(),
        namespace: "default".into(),
    }
}

#[tokio::test]
async fn one_way_client_reports_unknown_peers_and_an_empty_broadcast() {
    let node =
        MembershipService::start("127.0.0.1:0".parse().unwrap(), member("one-way"), vec![], 8)
            .await
            .unwrap();
    let client = node.application_client();
    assert_eq!(
        client
            .send("unknown", "fixture", b"event".to_vec())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    assert_eq!(
        client
            .broadcast("fixture", b"event".to_vec())
            .await
            .unwrap(),
        0
    );
    node.close().await.unwrap();
}

#[tokio::test]
async fn broadcast_uses_current_selection_when_first_polled() {
    let bind = "127.0.0.1:0".parse().unwrap();
    let (observed, mut deliveries) = tokio::sync::mpsc::unbounded_channel();
    let start_receiver = |id, seeds| {
        let observed = observed.clone();
        MembershipService::start_with_host(
            bind,
            member(id),
            seeds,
            8,
            None,
            Some(ApplicationResponder::new(vec![ApplicationRoute::new(
                "fixture",
                Some(1),
                move |sender| {
                    observed.send((id, sender.id.clone())).unwrap();
                    Some(vec![9])
                },
            )])),
        )
    };
    let a = MembershipService::start(bind, member("a"), vec![], 8)
        .await
        .unwrap();
    let seeds = vec![a.address().to_string()];
    let b = start_receiver("b", seeds.clone()).await.unwrap();
    let c = start_receiver("c", seeds).await.unwrap();
    timeout(Duration::from_secs(8), async {
        a.subscribe()
            .wait_for(|peers| peers.len() == 2)
            .await
            .unwrap();
        b.subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "a"))
            .await
            .unwrap();
        c.subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "a"))
            .await
            .unwrap();
    })
    .await
    .unwrap();
    let excluded = Arc::new(AtomicBool::new(false));
    let client = a.application_client().with_selection({
        let excluded = Arc::clone(&excluded);
        Arc::new(move |peer| peer.id != "c" || !excluded.load(Ordering::Acquire))
    });

    let future = client.broadcast("fixture", vec![7]);
    excluded.store(true, Ordering::Release);
    assert_eq!(future.await.unwrap(), 1);
    assert_eq!(
        timeout(Duration::from_secs(2), deliveries.recv())
            .await
            .unwrap(),
        Some(("b", "a".into()))
    );
    assert_eq!(
        client
            .send("c", "fixture", vec![7])
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    assert!(
        timeout(Duration::from_millis(100), deliveries.recv())
            .await
            .is_err()
    );

    excluded.store(false, Ordering::Release);
    assert_eq!(client.broadcast("fixture", vec![7]).await.unwrap(), 2);
    let left = timeout(Duration::from_secs(2), deliveries.recv())
        .await
        .unwrap()
        .unwrap();
    let right = timeout(Duration::from_secs(2), deliveries.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        std::collections::BTreeSet::from([left, right]),
        [("b", "a".into()), ("c", "a".into()),]
            .into_iter()
            .collect()
    );
    c.close().await.unwrap();
    b.close().await.unwrap();
    a.close().await.unwrap();
}

#[tokio::test]
async fn requests_cross_owned_services_and_release_on_timeout_and_shutdown() {
    let bind = "127.0.0.1:0".parse().unwrap();
    let received = Arc::new(Notify::new());
    let responding = Arc::new(AtomicBool::new(true));
    let responder = MembershipService::start_with_host(
        bind,
        member("responder"),
        vec![],
        8,
        None,
        Some(ApplicationResponder::new(vec![ApplicationRoute::new(
            "fixture",
            Some(0),
            {
                let received = Arc::clone(&received);
                let responding = Arc::clone(&responding);
                move |_| {
                    if responding.load(Ordering::Relaxed) {
                        Some(b"fixture-answer".to_vec())
                    } else {
                        received.notify_one();
                        None
                    }
                }
            },
        )])),
    )
    .await
    .unwrap();
    let requester = MembershipService::start(
        bind,
        member("requester"),
        vec![responder.address().to_string()],
        8,
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(8), async {
        let _ = requester
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "responder"))
            .await
            .unwrap();
        let _ = responder
            .subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "requester"))
            .await
            .unwrap();
    })
    .await
    .expect("both services admitted each other");

    let client = requester.application_client();
    assert_eq!(
        client
            .request("unknown", "fixture", Vec::new(), Duration::from_secs(2))
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );

    // A truncated payload belongs to one TCP connection. The listener must
    // still deliver the next well-formed request to the registered handler.
    use tokio::io::AsyncWriteExt;
    for truncated in [&[0, 0][..], &[0, 0, 0, 2, 1][..]] {
        let mut connection = tokio::net::TcpStream::connect(responder.address())
            .await
            .unwrap();
        connection.write_all(truncated).await.unwrap();
        connection.shutdown().await.unwrap();
    }
    let answer = client
        .request("responder", "fixture", Vec::new(), Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(answer, b"fixture-answer");

    responding.store(false, Ordering::Relaxed);
    let elapsed = client
        .request(
            "responder",
            "fixture",
            Vec::new(),
            Duration::from_millis(100),
        )
        .await
        .unwrap_err();
    assert_eq!(elapsed.kind(), ErrorKind::TimedOut);
    timeout(Duration::from_secs(2), received.notified())
        .await
        .unwrap();

    responding.store(true, Ordering::Relaxed);
    assert_eq!(
        client
            .request("responder", "fixture", Vec::new(), Duration::from_secs(2))
            .await
            .unwrap(),
        b"fixture-answer"
    );

    responding.store(false, Ordering::Relaxed);
    let (result, closed) = tokio::join!(
        client.request("responder", "fixture", Vec::new(), Duration::from_secs(30)),
        async {
            timeout(Duration::from_secs(2), received.notified())
                .await
                .expect("request reached peer before shutdown");
            requester.close().await
        }
    );
    assert_eq!(result.unwrap_err().kind(), ErrorKind::BrokenPipe);
    closed.unwrap();
    responder.close().await.unwrap();
}

#[tokio::test]
async fn request_checks_membership_when_polled_after_peer_departure() {
    use crate::p2p_membership_service::ParticipationState;
    use std::sync::atomic::AtomicUsize;

    let bind = "127.0.0.1:0".parse().unwrap();
    let requester = MembershipService::start(bind, member("requester"), vec![], 8)
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let responder = MembershipService::start_with_host(
        bind,
        member("responder"),
        vec![requester.address().to_string()],
        8,
        None,
        Some(ApplicationResponder::new(vec![ApplicationRoute::new(
            "fixture",
            Some(0),
            {
                let calls = Arc::clone(&calls);
                move |_| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Some(b"answer".to_vec())
                }
            },
        )])),
    )
    .await
    .unwrap();
    let mut peers = requester.subscribe();
    let mut reciprocal = responder.subscribe();
    let wait = Duration::from_secs(8);
    let request_timeout = Duration::from_secs(2);
    let contains = |members: &[Arc<Member>]| members.iter().any(|peer| peer.id == "responder");
    timeout(wait, async {
        let _ = peers.wait_for(|peers| contains(peers)).await.unwrap();
        let _ = reciprocal
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "requester"))
            .await
            .unwrap();
    })
    .await
    .expect("both owners published the initial membership");
    let client = requester.application_client();
    let request = || client.request("responder", "fixture", Vec::new(), request_timeout);
    assert_eq!(request().await.unwrap(), b"answer");
    let pending = request();

    responder
        .set_participation(ParticipationState::Left)
        .await
        .unwrap();
    let _ = timeout(wait, peers.wait_for(|peers| !contains(peers)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.await.unwrap_err().kind(), ErrorKind::NotFound);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(reciprocal.borrow_and_update().is_empty());

    responder.close().await.unwrap();
    requester.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires the pinned Java PeerApplicationReplyProbe classpath"]
async fn rust_request_is_answered_by_the_original_java_peer() {
    use std::process::Stdio;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        process::Command,
    };

    let classpath = std::env::var_os("NANOFAAS_JAVA_APPLICATION_REPLY_CLASSPATH")
        .expect("Java application reply probe classpath");
    let mut java = Command::new("java")
        .args([
            "-Dreactor.netty.ioWorkerCount=2",
            "-Dio.netty.transport.noNative=true",
            "-cp",
        ])
        .arg(classpath)
        .arg("it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerApplicationReplyProbe")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(java.stdout.take().unwrap()).lines();
    let ready = timeout(Duration::from_secs(8), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let seed = ready.strip_prefix("READY ").expect("Java loopback seed");
    let rust = MembershipService::start(
        "127.0.0.1:0".parse().unwrap(),
        member("rust-requester"),
        vec![seed.into()],
        8,
    )
    .await
    .unwrap();
    let _ = timeout(
        Duration::from_secs(8),
        rust.subscribe()
            .wait_for(|peers| peers.iter().any(|peer| peer.id == "java-responder")),
    )
    .await
    .unwrap()
    .unwrap();

    let data = b"Rust to Java".to_vec();
    let received = rust
        .application_client()
        .request(
            "java-responder",
            "fixture.echo",
            data.clone(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    assert_eq!(received, data);
    rust.close().await.unwrap();
    java.stdin.take().unwrap().write_all(b"\n").await.unwrap();
    assert!(
        timeout(Duration::from_secs(8), java.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}
