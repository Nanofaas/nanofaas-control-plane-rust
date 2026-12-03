# Original EndpointSliceWatcher service-label notification defect

The unchanged original Java EndpointSliceWatcher at8a681ff4 is compiled and executed with pinned Fabric88.0.0 binaries. A test KubernetesClientImpl subclass replaces only the discovery DSL with dynamic proxies that capture the original ResourceEventHandler and provide a controlled informer Store. No production class is replaced. No watch HTTP, real cluster, provider pool or Kubernetes admission controller is executed.

The fixture confirms namespace/label-exists selector/30-second resync configuration, initializes a slice for service-a, and verifies that a same-service address update refreshes a callback-driven consumer cache. It then changes only the service label to service-b, updates the controlled store before invoking the captured original onUpdate, and observes:

- Only service-b is notified.
- readyBackends(service-a) is empty, while the callback-driven cache for service-a retains the previous address.
- service-b sees the address.
- Invoking onUpdate(current,current), the callback shape used by Fabric8 ProcessorStore.resync, still notifies only service-b. This is a simulated resync callback, not an elapsed30-second timer test.

KubernetesManagedDeploymentProvider.refresh(service) refreshes only the named function's pool, so the stale-pool impact follows from source integration; this fixture proves notification/cache behavior rather than running that provider. Kubernetes1.33 ValidateEndpointSliceUpdate explicitly protects addressType, not the service label: https://github.com/kubernetes/kubernetes/blob/v1.33.0/pkg/apis/discovery/validation/validation.go . This is source evidence, not a real API update test.

Run run.py with --java-repo, --jdk, repeated --jar-dir as in ../k8s-raw-transport-retry/README.md, plus the pinned kubernetes-model-discovery8.0.0 directory and a fresh --output directory. All original-source/driver/JAR/result hashes are checked. downloads.json records the discovery artifact/POM checksums. The Java checkout and SDKs are unchanged.
