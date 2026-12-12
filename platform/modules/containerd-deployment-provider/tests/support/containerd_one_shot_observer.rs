use super::*;

#[tokio::test]
async fn one_shot_execution_cannot_reserve_a_second_replica() {
    let admission = Arc::new(ContainerdAdmission::default());
    let function = "one-shot";
    admission.replace(function, Vec::new(), None);
    let slot = |id: &str| one_shot_slot(&admission, id, "http://127.0.0.1:8080", id);
    let probe = ReadinessProbe::new().unwrap();
    assert!(admission.install_one_shot(
        function,
        vec![slot("attempt-a"), slot("attempt-b")],
        &probe,
        Duration::from_millis(50),
    ));

    let reserved = admission.acquire(function, "execution-a", 1).unwrap();
    assert!(admission.acquire(function, "execution-a", 2).is_none());
    drop(reserved);

    let mut dispatched = admission.acquire(function, "execution-a", 2).unwrap();
    assert!(dispatched.mark_dispatched());
    drop(dispatched);
    assert!(admission.acquire(function, "execution-a", 3).is_none());
    assert!(admission.acquire(function, "execution-b", 1).is_some());
}

fn receipt_reply(
    state: &str,
    incarnation: &str,
    execution_id: &str,
    attempt: i32,
) -> crate::kubernetes_http_fixture::Reply {
    crate::kubernetes_http_fixture::Reply::Json(
        200,
        serde_json::json!({
            "state": state,
            "incarnation": incarnation,
            "executionId": execution_id,
            "dispatchAttempt": attempt,
            "handlerStarted": true,
            "occupancySeconds": 0.125
        }),
    )
}

#[tokio::test]
async fn pending_release_wait_cannot_claim_a_replacement_slot() {
    use tokio::time::Instant;

    let admission = Arc::new(ContainerdAdmission::default());
    let probe = ReadinessProbe::new().unwrap();
    let endpoint = "http://127.0.0.1:8080";
    assert!(admission.install_one_shot(
        "fn",
        vec![one_shot_slot(&admission, "old", endpoint, "r1")],
        &probe,
        Duration::from_secs(1),
    ));
    let mut previous = admission.acquire("fn", "previous", 1).unwrap();
    assert!(previous.mark_dispatched());
    drop(previous);
    let waiting = admission.acquire_releasing_one_shot(
        "fn",
        "waiting",
        1,
        Instant::now() + Duration::from_secs(1),
    );
    tokio::pin!(waiting);
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("expected a receipt wait"),
        () = std::future::ready(()) => {},
    }
    admission.close_and_take("fn");
    assert!(admission.install_one_shot(
        "fn",
        vec![one_shot_slot(&admission, "new", endpoint, "r2")],
        &probe,
        Duration::from_secs(1),
    ));
    tokio::select! {
        biased;
        result = &mut waiting => assert!(result.is_none()),
        () = std::future::ready(()) => panic!("replacement must end the old wait"),
    }
    assert!(admission.acquire("fn", "fresh", 1).is_some());
    admission.join_shutdown().await.unwrap();
}

async fn wait_for_requests(runtime: &crate::kubernetes_http_fixture::Fixture, count: usize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.requests().len() < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the bounded observer reached the fixture");
}

fn one_shot_slot(
    admission: &Arc<ContainerdAdmission>,
    engine_id: &str,
    base_url: &str,
    incarnation: &str,
) -> Arc<OneShotReplica> {
    Arc::new(
        OneShotReplica::adopt_with_incarnation_and_wake(
            engine_id.to_owned(),
            base_url.to_owned(),
            incarnation.to_owned(),
            admission.one_shot_wake(),
        )
        .unwrap(),
    )
}

/// The single admission observer releases only the exact RELEASED receipt.
/// A gate holds each response so the intermediate sent state is deterministic;
/// ACTIVE, a foreign incarnation and a different attempt all remain
/// fail-closed, and a successor cannot claim the slot until the exact proof
/// arrives.
#[tokio::test]
async fn one_shot_observer_releases_only_the_matching_receipt() {
    use crate::kubernetes_http_fixture::{Fixture, Gate, Reply};

    let runtime = Fixture::start().await;
    let probe = ReadinessProbe::new().unwrap();
    let admission = Arc::new(ContainerdAdmission::default());
    let slot = one_shot_slot(
        &admission,
        "engine-1",
        &format!("http://{}", runtime.addr),
        "r1",
    );
    assert!(admission.install_one_shot(
        "one-shot",
        vec![Arc::clone(&slot)],
        &probe,
        Duration::from_millis(5),
    ));

    let path = "/runtime/executions/exec";
    let active = Arc::new(Gate::new(2));
    let foreign_incarnation = Arc::new(Gate::new(2));
    let foreign_attempt = Arc::new(Gate::new(2));
    let exact = Arc::new(Gate::new(2));
    runtime.push(
        "GET",
        path,
        Reply::Gate {
            gate: Arc::clone(&active),
            response: Box::new(receipt_reply("ACTIVE", "r1", "exec", 1)),
        },
    );
    runtime.push(
        "GET",
        path,
        Reply::Gate {
            gate: Arc::clone(&foreign_incarnation),
            response: Box::new(receipt_reply("RELEASED", "other", "exec", 1)),
        },
    );
    runtime.push(
        "GET",
        path,
        Reply::Gate {
            gate: Arc::clone(&foreign_attempt),
            response: Box::new(receipt_reply("RELEASED", "r1", "exec", 2)),
        },
    );
    runtime.push(
        "GET",
        path,
        Reply::Gate {
            gate: Arc::clone(&exact),
            response: Box::new(receipt_reply("RELEASED", "r1", "exec", 1)),
        },
    );

    let mut lease = admission.acquire("one-shot", "exec", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);
    assert!(slot.is_sent());

    wait_for_requests(&runtime, 1).await;
    assert!(slot.owns_execution("exec"));
    assert!(admission.acquire("one-shot", "exec", 2).is_none());
    assert!(admission.acquire("one-shot", "other", 1).is_none());
    active.arrive_and_wait().await;

    wait_for_requests(&runtime, 2).await;
    assert!(slot.owns_execution("exec"));
    assert!(admission.acquire("one-shot", "other", 1).is_none());
    foreign_incarnation.arrive_and_wait().await;

    wait_for_requests(&runtime, 3).await;
    assert!(slot.owns_execution("exec"));
    assert!(admission.acquire("one-shot", "other", 1).is_none());
    foreign_attempt.arrive_and_wait().await;

    wait_for_requests(&runtime, 4).await;
    assert!(slot.owns_execution("exec"));
    exact.arrive_and_wait().await;

    tokio::time::timeout(Duration::from_secs(2), async {
        while !slot.is_idle() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the matching RELEASED receipt reopens the slot");
    assert!(!slot.owns_execution("exec"));
    assert!(admission.acquire("one-shot", "exec", 1).is_some());

    // The idle membership must not keep probing after the release.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(runtime.requests().len(), 4);
    admission.begin_shutdown();
    admission.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

/// An idle one-shot membership and an ordinary membership schedule no receipt
/// probe. The observer starts only when the composition gains a one-shot slot
/// and stays idle until a dispatch is sent.
#[tokio::test]
async fn idle_and_ordinary_membership_produce_no_receipt_probes() {
    use crate::kubernetes_http_fixture::Fixture;

    let runtime = Fixture::start().await;
    let probe = ReadinessProbe::new().unwrap();
    let admission = Arc::new(ContainerdAdmission::default());
    admission.replace("ordinary", Vec::new(), None);
    let slot = one_shot_slot(
        &admission,
        "engine-1",
        &format!("http://{}", runtime.addr),
        "r1",
    );
    assert!(admission.install_one_shot("idle", vec![slot], &probe, Duration::from_millis(5),));

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(runtime.requests().is_empty());
    admission.begin_shutdown();
    admission.join_shutdown().await.unwrap();
    runtime.shutdown().await;
}

#[tokio::test]
async fn closing_aborts_the_inflight_probe_and_keeps_the_sent_slot_fenced() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::kubernetes_http_fixture::{Fixture, Reply};

    let runtime = Fixture::start().await;
    let probe = ReadinessProbe::new().unwrap();
    let admission = Arc::new(ContainerdAdmission::default());
    let slot = one_shot_slot(
        &admission,
        "engine-1",
        &format!("http://{}", runtime.addr),
        "r1",
    );
    let closed = Arc::new(AtomicUsize::new(0));
    runtime.push(
        "GET",
        "/runtime/executions/exec",
        Reply::HoldWithCounter(Arc::clone(&closed)),
    );
    assert!(admission.install_one_shot(
        "one-shot",
        vec![Arc::clone(&slot)],
        &probe,
        Duration::from_millis(5),
    ));
    let mut lease = admission.acquire("one-shot", "exec", 1).unwrap();
    assert!(lease.mark_dispatched());
    drop(lease);
    wait_for_requests(&runtime, 1).await;

    admission.begin_shutdown();
    admission.join_shutdown().await.unwrap();
    admission.join_shutdown().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while closed.load(Ordering::SeqCst) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown cancelled the in-flight probe");
    assert_eq!(runtime.requests().len(), 1);
    assert!(slot.is_sent());
    assert!(slot.owns_execution("exec"));
    assert!(!slot.routable());
    assert!(admission.acquire("one-shot", "other", 1).is_none());
    runtime.shutdown().await;
}

#[tokio::test]
async fn shutdown_before_first_install_is_terminal() {
    let probe = ReadinessProbe::new().unwrap();
    let admission = Arc::new(ContainerdAdmission::default());
    admission.begin_shutdown();
    let slot = one_shot_slot(&admission, "engine-1", "http://127.0.0.1:8080", "r1");
    assert!(!admission.install_one_shot("one-shot", vec![slot], &probe, Duration::from_millis(5),));
    admission.join_shutdown().await.unwrap();
    assert!(admission.acquire("one-shot", "exec", 1).is_none());
}
