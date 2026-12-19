# Kubernetes DELETE and persisted resource identity

A recovery record can survive startup with a namespace or resource names that
reconcile refuses. Deletion previously derived names from the function name and
the provider's current namespace. If the names disagreed, teardown could target
unrelated objects and the control plane could forget the catalog record.

The local Rust fixture extends
`startup_reconciles_saved_replica_target_and_retains_failed_sibling`. It loads a
healthy function and a sibling with mismatched persisted Deployment and Service
identifiers. The original code returned success when asked to remove the
hidden sibling. The corrected path validates the target under the serialized
catalog mutation boundary before detaching the registry entry. It returns
`503 SERVICE_UNAVAILABLE`, sends zero additional Kubernetes writes and
retains the recovery record. The 19 default-profile managed lifecycle tests
passed, including a retry after partial deletion for a valid target.

The Java call chain was traced at `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
The runtime reproduction here used the Rust port and a Kubernetes HTTP fixture.
[Java issue #308](https://github.com/Nanofaas/nanofaas-control-plane-java/issues/308)

The child-process regression
`binary_refuses_delete_in_a_different_kubernetes_namespace` supplies valid
Deployment and Service names from a different namespace. The actual HTTP API
returns 503. The local Kubernetes fixture records only GET requests, and the
saved registration is semantically identical after the attempt. The combined
feature-enabled `catalog_restart` and `openapi_routes` run passed 16 tests.
