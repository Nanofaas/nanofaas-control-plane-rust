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
    p2p_membership_service::{ApplicationResponder, ApplicationRoute, MembershipService},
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
