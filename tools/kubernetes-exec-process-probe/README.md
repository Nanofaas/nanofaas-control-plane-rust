# Async exec process feasibility

Run locally on Linux with the pinned Rust toolchain and fetched dependencies:

```sh
python3 tools/kubernetes-exec-process-probe/run.py
```

The runner creates a uniquely named disposable Cargo example and removes only
its source afterward. It enables existing dependency feature `tokio/process`
for this command; no manifest or lockfile is changed and no .local file is used.
Cargo metadata before/after on x86_64-unknown-linux-gnu found zero added/removed
packages. Tokio remains the locked 1.54.1. This is not an all-platform graph or
release-footprint measurement.

Root verified:

- On a current-thread runtime, an async task writes/closes a child's stdin while
  the owner awaits output. Completion requires that task's progress, avoiding
  timing-race assertions under load.
- stdout and stderr are separately captured, including a nonzero exit status.
- Aborting the owner of `wait_with_output` with `kill_on_drop(true)` kills and
  reaps the direct child; its Linux /proc entry disappears while the runtime
  remains alive. The test allows three seconds for reaping.
- The deliberate synchronous-process control fails at the expected runtime
  progress assertion. The runner verifies this specific failure, not merely a
  nonzero command exit.

The first successful run compiled in 13 seconds with warm dependencies; this is
not a benchmark. No sockets, remote tests or real credentials are involved.

This establishes a simpler candidate than an uncancellable spawn_blocking
process. It does not prove process-group/descendant cleanup, Windows behavior,
credential parsing, Java cancellation parity, output limits, or D29 protection
in the future product executor. Tokio's Command.output forces both streams to
pipes; an executor that discards stderr should configure stdio then spawn and
wait_with_output instead. Do not claim stderr is discarded merely by setting
it before calling output.
# Later cancellation evidence (2026-12-04)

The original single successful cancellation is a feasibility observation, not
a robust reaping guarantee. The executor regression exposed zombies: eight
isolated root repeats failed, and five host repeats outside the sandbox failed.
Root observed a killed `sleep` child in `/proc` state Z while its runtime lived.

`reap-race.py` / `reap-race.rs` isolate this with native Tokio 1.54.1 and compare
two alternatives. Root observed native 5/5 failures, preregistered SIGCHLD 5/5
failures, and explicit owned async-wait cleanup 8/8 passes. Run with the pinned
toolchain and cached dependencies:

```sh
python3 tools/kubernetes-exec-process-probe/reap-race.py --attempts 3
```

The diagnostic expects to reproduce the native/control failure and requires
every owned-cleanup run to pass. It fails explicitly if the race is not observed;
it is not a permanent general CI gate or proof that every scheduling interleaving
is covered. A future dependency fix requires revisiting this expectation.
No product or manifest files are retained by the runner, and no new package,
process supervisor or periodic task is added. Only the diagnostic's cancellation
owner spawns a task to await the single killed child. Runtime shutdown and
descendant processes remain outside this probe.

The upstream [Tokio #8749](https://github.com/tokio-rs/tokio/issues/8749)
documents an orphan-queue race affecting 1.54.1;
[PR #8750](https://github.com/tokio-rs/tokio/pull/8750) merged a fix on November 9.
The changelog inspected on December 4 still listed 1.54.1 as the latest release;
no released fix was verified. The product workaround must remain narrow and
be reassessed when a fixed release is adopted and local regressions pass.
