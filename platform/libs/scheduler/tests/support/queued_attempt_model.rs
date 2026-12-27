use super::*;
use crate::{
    config::AdmissionProfile,
    queue::{QueueRuntime, QueuedGrant, QueuedTicket},
};
use std::collections::BTreeSet;

const INPUT_BYTES: usize = 16;

struct Job {
    id: String,
    function: usize,
    attempt: i32,
    expires_on_pass: bool,
    _owner: Arc<ExecutionOwnership>,
    grants: tokio::sync::mpsc::Receiver<QueuedGrant>,
    in_flight: Option<QueuedGrant>,
    result: oneshot::Receiver<Arc<TerminalAnswer>>,
}

impl Job {
    fn check_terminal(
        mut self,
        shared: &InvocationShared,
        state: TerminalState,
        code: Option<&str>,
    ) {
        let delivered = self.result.try_recv().expect("exactly one terminal answer");
        assert_eq!(delivered.state, state);
        assert_eq!(
            delivered
                .error
                .as_ref()
                .and_then(|error| error.code.as_deref()),
            code
        );
        let ExecutionStatusSnapshot::Terminal { answer, .. } =
            shared.status_snapshot(&self.id).expect("archived outcome")
        else {
            panic!("{} remained live after settlement", self.id);
        };
        assert!(Arc::ptr_eq(&answer, &delivered));
        assert!(self.grants.try_recv().is_err());
        shared.remove_completed(&self.id);
    }
}

#[tokio::test]
async fn seeded_scheduler_model_keeps_retries_and_terminal_outcomes_consistent() {
    // No await inside the model. The real worker is parked on this thread while
    // the test advances the same engine one pass at a time.
    let config = Config {
        experimental_in_memory: true,
        admission_profile: AdmissionProfile::FunctionQueue,
        initial_strategy: "shared-queue".into(),
        retry_initial_backoff: Duration::from_nanos(1),
        retry_max_backoff: Duration::from_nanos(1),
        ..Config::default()
    };
    let capacity = Arc::new(CapacityRegistry::new());
    let shared =
        InvocationShared::with_capacity(config.clone(), capacity.clone(), capacity.clone())
            .unwrap();
    let runtime = QueueRuntime::start(&shared, Arc::clone(&capacity), &config).unwrap();
    let engine = runtime.engine_for_test();
    let strategies = runtime.registered_strategy_ids();
    let generations = [
        capacity.register("echo", 1).unwrap(),
        capacity.register("other", 1).unwrap(),
    ];
    let mut enabled = [true, true];
    let mut active = Vec::<Job>::new();
    let failure = Arc::new(TerminalAnswer::error(
        "MODEL_FAILURE",
        "attempt failed".into(),
        Some(503),
    ));
    let success = Arc::new(TerminalAnswer::success());
    let mut seed = 208_u64;
    let mut admitted = 0;
    let mut settled = 0;
    let mut succeeded = 0;
    let mut exhausted = 0;
    let mut expired = 0;
    let mut removed = 0;
    let mut retried = 0;
    let mut fenced = 0;
    let mut dispatched = BTreeSet::new();
    let mut peak_jobs = 0;

    for step in 0..10_000 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let function = ((seed >> 8) % 2) as usize;
        let index = (seed >> 16) as usize % active.len().max(1);
        match seed % 9 {
            0 | 1 if active.len() < 12 => {
                let id = format!("model-{step}");
                let generation = &generations[function];
                let owner = Arc::new(
                    shared
                        .admit_execution(&generation.function, generation.id, INPUT_BYTES)
                        .unwrap(),
                );
                let (sender, grants) = tokio::sync::mpsc::channel(2);
                let (waiter, result) = oneshot::channel();
                let input = owner.retain_queued_input().unwrap();
                shared
                    .insert_live_queued(
                        &id,
                        &generation.function,
                        generation.id,
                        1,
                        SystemTime::now(),
                        owner.logical_released(),
                        owner.input_references(),
                        Arc::new(Notify::new()),
                        Some(waiter),
                        true,
                        None,
                        None,
                        Arc::downgrade(&owner),
                        sender.clone(),
                        12,
                        InvocationKind::Sync,
                    )
                    .unwrap();
                let now = Instant::now();
                let expires_on_pass = (seed >> 24).is_multiple_of(5);
                let ticket = QueuedTicket::new(input, Arc::clone(&owner), sender);
                assert!(
                    runtime
                        .enqueue_ticket(
                            &id,
                            1,
                            generation.clone(),
                            now,
                            expires_on_pass.then_some(now),
                            ticket,
                            12,
                        )
                        .is_ok()
                );
                active.push(Job {
                    id,
                    function,
                    attempt: 1,
                    expires_on_pass,
                    _owner: owner,
                    grants,
                    in_flight: None,
                    result,
                });
                admitted += 1;
            }
            2 => {
                let running = [
                    active
                        .iter()
                        .any(|job| job.function == 0 && job.in_flight.is_some()),
                    active
                        .iter()
                        .any(|job| job.function == 1 && job.in_flight.is_some()),
                ];
                let ready = active.iter().any(|job| {
                    job.in_flight.is_none()
                        && !job.expires_on_pass
                        && enabled[job.function]
                        && !running[job.function]
                });
                engine.pass().unwrap();
                let mut granted = 0;
                for index in (0..active.len()).rev() {
                    let job = &mut active[index];
                    if job.expires_on_pass {
                        active.swap_remove(index).check_terminal(
                            &shared,
                            TerminalState::Timeout,
                            Some("QUEUE_TIMEOUT"),
                        );
                        expired += 1;
                        settled += 1;
                    } else if let Ok(grant) = job.grants.try_recv() {
                        assert!(job.in_flight.is_none(), "duplicate grant at step {step}");
                        assert!(enabled[job.function] && !running[job.function]);
                        assert_eq!(grant.lease.generation(), &generations[job.function]);
                        assert_eq!(grant.attempt, job.attempt);
                        assert!(dispatched.insert((job.id.clone(), grant.attempt)));
                        job.in_flight = Some(grant);
                        granted += 1;
                    }
                }
                assert_eq!(granted, usize::from(ready), "pass {step}");
            }
            3 | 4 if active.get(index).is_some_and(|job| job.in_flight.is_some()) => {
                let job = &mut active[index];
                let attempt = job.attempt;
                let failed = seed % 9 == 4;
                let answer = if failed { &failure } else { &success };
                let waiters = shared.complete_callback(&job.id, Some(attempt), answer);
                drop(job.in_flight.take());
                if failed && attempt == 1 {
                    assert!(waiters.is_empty(), "retry must not conclude the caller");
                    job.attempt = 2;
                    retried += 1;
                } else {
                    assert_eq!(waiters.len(), 1);
                    for waiter in waiters {
                        waiter.send(Arc::clone(answer)).unwrap();
                    }
                    assert!(
                        shared
                            .complete_callback(&job.id, Some(attempt), &failure)
                            .is_empty()
                    );
                    let job = active.swap_remove(index);
                    if failed {
                        job.check_terminal(&shared, TerminalState::Error, Some("MODEL_FAILURE"));
                        exhausted += 1;
                    } else {
                        job.check_terminal(&shared, TerminalState::Success, None);
                        succeeded += 1;
                    }
                    settled += 1;
                }
            }
            5 if active.get(index).is_some_and(|job| job.in_flight.is_none()) => {
                let job = active.swap_remove(index);
                runtime.remove_execution(&job.id);
                runtime.remove_execution(&job.id);
                job.check_terminal(&shared, TerminalState::Error, Some("FUNCTION_REMOVED"));
                removed += 1;
                settled += 1;
            }
            6 => {
                enabled[function] = !enabled[function];
                capacity.set_effective_concurrency(
                    &generations[function].function,
                    i32::from(enabled[function]),
                );
                engine.signal();
            }
            7 => {
                // Sync-only recipes still exercise the model without inventing a second index.
                engine
                    .switch_to(strategies[function % strategies.len()])
                    .unwrap();
            }
            8 if active.get(index).is_some_and(|job| job.attempt == 2) => {
                assert!(
                    shared
                        .complete_callback(&active[index].id, Some(1), &success)
                        .is_empty()
                );
                fenced += 1;
            }
            _ => {}
        }

        peak_jobs = peak_jobs.max(active.len());
        assert_eq!(admitted, settled + active.len(), "step {step}");
        let snapshot = shared.snapshot();
        assert_eq!(snapshot.live, active.len(), "step {step}");
        assert_eq!(snapshot.executions_global, active.len());
        assert_eq!(snapshot.input_bytes_global, active.len() * INPUT_BYTES);
        assert_eq!(snapshot.input_references, active.len() * 2);
        let mut queued = [0; 2];
        let mut running = [0; 2];
        for job in &active {
            let ExecutionStatusSnapshot::Live { status, .. } =
                shared.status_snapshot(&job.id).unwrap()
            else {
                panic!("unexpected terminal job {} at step {step}", job.id)
            };
            if job.in_flight.is_some() {
                assert_eq!(status, "running");
                running[job.function] += 1;
            } else {
                assert_eq!(status, "queued");
                queued[job.function] += 1;
            }
        }
        for (index, generation) in generations.iter().enumerate() {
            assert_eq!(
                engine.reserved_count_for(&generation.function),
                queued[index]
            );
            assert_eq!(capacity.in_flight(&generation.function), running[index]);
        }
        assert_eq!(engine.reserved_count_total(), queued.iter().sum::<usize>());
    }

    assert!(peak_jobs > 1);
    assert!(
        [succeeded, exhausted, expired, removed, retried, fenced]
            .into_iter()
            .all(|count| count > 0),
        "missing model coverage: success={succeeded}, exhaustion={exhausted}, expiry={expired}, removal={removed}, retry={retried}, stale callback={fenced}"
    );
    shared.begin_shutdown();
    runtime.dispose();
    drop(active);
    runtime.close().await.unwrap();
    let drained = shared.snapshot();
    assert_eq!(
        (
            drained.live,
            drained.executions_global,
            drained.input_bytes_global,
            drained.input_references
        ),
        (0, 0, 0, 0)
    );
    assert_eq!(engine.reserved_count_total(), 0);
}
