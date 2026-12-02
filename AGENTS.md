# Working on NanoFaaS Rust

Read `README.md`, `docs/ROADMAP.md` and the design linked there before changing code.

## Scope and ownership

- Port the control plane, all 13 modules and CLI. Existing SDKs must remain unchanged.
- Treat the sibling Java repository as read-only reference, pinned to the baseline in the design. Do not overwrite upstream work or change its CI.
- Codex owns architecture, milestone acceptance and independent review. DeepSeek via the user-specified Claude launcher implements bounded assignments, with explicit `--effort xhigh`.
- The user has explicitly requested continuous execution and delegated routine decisions. Do not stop after planning or between milestones to request routine approval; continue with the next authorized task. Ask only for a material scope/compatibility change or a genuinely missing authorization.
- Do not infer completion from an agent report. Inspect changes and run the relevant checks.

## Engineering constraints

- All execution tests run locally. Do not create VMs or move application testing to the inference server.
- No default optional modules. Keep heavyweight backend, WASM and CLI dependencies out of the core binary.
- Numeric footprint figures in the design are exploratory. Do not trade correctness or scope for an arbitrary MiB target.
- Bound resource ownership, queues and retained bytes. Preserve timeout, retry, callback and idempotency semantics.
- Never silently accept a feature the current implementation does not support. Label partial milestones and track temporary incompatibilities explicitly.
- No SDK edits, broad rewrites, speculative plugin framework or one-crate-per-module scaffolding without a concrete reason.
- Prefer the simplest implementation that preserves the required behavior and resource ownership. The user explicitly authorizes simplification: reuse existing mechanisms, remove replaced state, and avoid parallel authorities or abstractions for hypothetical needs.

## Delivery

- Consult the current task's plan for verification commands. The local Rust toolchain is installed; source `.local/toolchain-env.sh` when needed. Use locked/offline Cargo checks and the existing local integration harnesses, with no SDK edits or remote application tests.
- Report checks actually run and distinguish mocked contracts from real runtime integration.
- Keep raw Claude transcripts, credentials, local profiles and benchmark artifacts out of Git. Publish concise evidence with artifact hashes and reproduction instructions.
- Do not publish images, deploy, merge upstream changes or modify infrastructure as an implicit testing step.
