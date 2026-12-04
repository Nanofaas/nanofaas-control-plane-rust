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
