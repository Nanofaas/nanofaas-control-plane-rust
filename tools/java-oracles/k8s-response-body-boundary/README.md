# Original Java response-body retry boundary

Two local socket scenarios use the unchanged original KubernetesClientConfig factory and pinned Fabric8/JdkHTTP8.0.0, with its normal management retry defaults. The peer receives a complete Deployment CREATE POST, responds201, then either declares100 response bytes but sends only an opening brace before closing, or sends the complete JSON array[] where a Deployment is expected.

Both operations fail with KubernetesClientException after exactly one request. The fixture keeps listening for another1.2s after the response (beyond the100ms first retry backoff); any second request receives a valid201 Deployment and makes the assertion fail. All server/client fixture waits are finite and joined. No real Kubernetes resources or credentials, no Java checkout/SDK changes.

Source trace: StandardHttpClient.consumeBytes wraps consumeBytesOnce in management retry; SendAsyncUtils.bytes waits for ByteArrayBodyHandler.getResult after that response future. Body consumption failure and subsequent deserialization are outside the header/send retry loop. These two observations establish their boundary, not all timeout, cancellation or body-error variants.

The Rust facade also returns the response before the caller consumes/decodes its body. Do not extend its retry loop to buffer/replay body failures based on an unverified assumption of Java behavior. A Rust integration regression remains required before public provider acceptance; this bundle proves the original Java outcome only.

Run run.py with the --java-repo/--jdk/repeated --jar-dir parameters from ../k8s-raw-transport-retry/README.md and a fresh --output directory. Original source, driver, dependencies and result hashes are verified; Kubernetes environment overrides are removed by the harness. No network downloads occur.
