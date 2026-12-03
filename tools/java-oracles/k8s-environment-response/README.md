# Original environment PATCH response decoding

Companion to ../k8s-environment-update: same verified original19 Java classes, original Fabric88.0.0/JdkHTTP and one provider constant-only standin. The loopback server returns HTTP200 with JSON `[]` for the PATCH. Original ResourceManager performs GET/GET/PATCH and raises KubernetesClientException rather than reporting success.

This controls the Rust implementation's response decoding: use a typed Deployment response, as with other kube resource operations, instead of accepting arbitrary response text. The probe does not exercise a real apiserver or prove all malformed/empty-response behavior.

Run `run.py` with the same --java-repo, --jdk, --jar-dir arguments documented in ../k8s-environment-update/README.md and a fresh --output directory. The runner verifies original source, driver, all JARs and canonical result hashes before comparing a fresh compile/replay. No SDK, Java production or Rust dependency changes.
