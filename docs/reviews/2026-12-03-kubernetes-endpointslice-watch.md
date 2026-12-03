# Private compact EndpointSlice observation — root review

Accepted as a **private test-only foundation**, with public watch-recovery
compatibility gates below. DeepSeek implemented at xhigh through the authorized
persistent launcher; Codex reviewed the source, requested corrections and ran
independent local checks. SDKs remain unchanged.

## Result

One owned worker observes the namespace with kube-runtime's paginated ListWatch
and service-label existence selector. Retained data contains slice identity,
service label and ready backend URLs, plus at most one compact pending list.
Full EndpointSlice objects are projected and discarded. A complete relist
replaces the old view atomically; omitted entries disappear. Backends are
sorted/deduplicated, readiness and termination follow the Java projection, and
IPv6 brackets depend on the exact address type. Local 30-second resync reports
services without an API relist. Callbacks run outside the store lock.

The observer owns cancellation before awaiting initial readiness. Startup
failure joins the worker; Drop cancels it. Shutdown retains its JoinHandle
while awaiting, so cancellation during the join still owns abort. Tests
observe connection closure with the process and shared client alive, including
a deliberately non-cancelled negative control.

Native kube-runtime hides clean EOF inside its reconnect loop. The existing
client facade now wraps successful watch response bodies to delay clean EOF
by one second. Frames pass through without collection; body errors disable the
EOF delay, ordinary responses are not delayed, and cancellation drops the
owned timer. No additional client buffer or vendored library was introduced.
The explicit private `for_watch` constructor uses this facade for fixed
credentials too; the existing `from_config` fixed-credential bypass remains.

## Independent review and corrections

- Root found the clean-EOF path bypassed outer error backoff. DeepSeek initially
  considered the private body constructor a blocker; root identified the
  public generic response-body parameter of `Client::new`, avoiding a fork.
- Root requested removal of a duplicate startup guard and preservation of
  JoinHandle ownership during shutdown. The cancellation test now polls into
  the pending join before dropping the future.
- Root identified the error-frame/EOF double-delay risk in the body adapter;
  errors now disable its EOF timer. This is distinct from in-band JSON ERROR
  events, whose timing difference remains below.
- Root fixed an incomplete constructor signature, reviewed the recorded test
  race after relist, and verified the corrected wait for an actual watch
  request. Formatting and clippy issues were resolved.
- Root added actual HTTP regressions for invalid Deployment JSON and a
  truncated201 response body. Both fail after one POST without replay, matching
  the original Java [body-boundary oracle](../../tools/java-oracles/k8s-response-body-boundary/README.md).

Final independent run: **910 passed, 0 failed, 1 ignored**, fmt and all-targets
clippy clean, source hashes identical before/after checks, normal core
dependency tree identical,262 SDK files unchanged. This includes26 observer,
4 response-body adapter and28 management retry tests. Lock resolution added29
cached development packages and removed no existing versions. See the
[machine-readable receipt](../testing/m4-kubernetes-endpointslice-watch.json).

## Gates before public integration

This does not enable DEPLOYMENT, a Pod pool, bootstrap, catalog/D23 or a public
Kubernetes feature. Tests use synthetic loopback HTTP, not an apiserver,
admission/RBAC, TLS watch, service-account discovery or a real cluster. No new
release footprint measurement is claimed.

**Full Fabric8 watch recovery is not yet equivalent.** Source and pinned-binary
inspection show Fabric88.0.0 treats a clean, zero-message watch closing within
two seconds with a resourceVersion as stale and reports410 to its informer.
Rust currently paces reconnects but native kube-runtime reuses the version.
Also, an in-band JSON ERROR followed by EOF can combine the observer's backoff
and the body adapter delay; error backoff resets on native events rather than
Java's successful handshake. Original runtime evidence and a deliberate
recovery-policy mapping/decision remain required before public exposure. The
one-second rate bound is not evidence of exact Java HTTP timing or recovery.

D25 is pending: Apply preserves Java's incoming-service-only notification on
label moves. No old-service correction has been silently accepted. Delete
reports its object's label; completed relists report the union of services.

### Original Java recovery gate: runtime evidence

The [published HTTP informer oracle](../../tools/java-oracles/k8s-empty-watch-recovery/README.md) now confirms the recovery distinction using two unchanged NanoFaaS classes and the real Fabric8 informer/store. Immediate empty close: two lists, watch version2 and changed backend. Slow empty close and in-band ERROR403: one list, watch version1 and unchanged backend. Fresh replay22970 passed all three; SHA640941d415772b0cd4e349028c3235d26b00106b7aeea9e7b4cc4f1b511e9e2d. The fixture deliberately invokes HTTP fallback rather than implementing WebSockets; no GKE/real-cluster or exact timing claim. This establishes the reference contract, not its Rust implementation.
