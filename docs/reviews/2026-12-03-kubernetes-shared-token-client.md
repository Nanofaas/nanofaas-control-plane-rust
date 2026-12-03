# Shared Kubernetes token-file client — accepted private foundation

DeepSeek implemented the bounded assignment at xhigh; Codex inspected the implementation and independently verified the final sources. This remains cfg(test), not an enabled provider.

The shared facade snapshots a native client and generation, releases the ownership lock before HTTP, and coalesces concurrent 401 refreshes. It rebuilds from the same explicit Config and replays a cloneable request once. Existing Api clones observe the replacement. Failed credential rebuilds publish nothing; non-cloneable bodies are not collected or replayed. Native retry settings are preserved.

Root review removed the facade entirely for fixed/non-file authentication, saving a buffer/worker and retained Config on that path, and removed a redundant generation check under the exclusive refresh guard. Root added tests for preserving native 503 retry, independent HTTP progress while another request is blocked, and returning 401 without replaying a streaming body. The refresh-failure assertion now checks the typed Auth error.

Final independent checks: **852 passed, 0 failed, 1 ignored**; 12 focused HTTP tests; fmt and clippy clean; normal core dependency tree unchanged; all 262 SDK file hashes unchanged. Source hashes before and after the checks match the accepted files. Evidence: [machine-readable record](../testing/m4-kubernetes-shared-token-client.json). Reproduce with the core test/fmt/clippy commands in the bounded plan, using the local toolchain and locked/offline Cargo.

The concurrent barrier test verifies one published refresh generation and one replay per caller; the exclusive guard establishes serialized construction in the source. Cancellation checks prove progress of other calls, not socket EOF or watcher shutdown. File-token mode retains one extra bounded 1024-message buffer/worker over the native client; old clients live only while outstanding owners retain them. No per-request task or historical client list is added.

Bootstrap selection, inline kubeconfig reload, exec/OIDC, HTTPS trust and watch integration remain separate gates. Management retry compatibility and approved D24 follow next. No release footprint was measured for this private test-only increment.
