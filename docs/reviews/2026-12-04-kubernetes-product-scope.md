# Kubernetes: product requirements before library parity

Following the user's scope challenge on 2026-12-04, this checkpoint changes
priorities, not the full-port objective or previously approved corrections.
All 13 modules, CLI, unchanged SDKs and local execution tests remain required.

## Evidence and limits

Inspected Java baseline: `8a681ff4a83badd28f8350f68f227737e8cb5ce8`.
Paths below are relative to the sibling Java repository.

| Capability | Product evidence | Next action |
| --- | --- | --- |
| In-cluster credentials | `deploy/k8s/control-plane-deployment.yaml` and `deploy/helm/nanofaas/templates/control-plane-deployment.yaml` select a ServiceAccount | Verify CA, token rotation and lifecycle through the real Rust provider |
| Outside-cluster kubeconfig | `platform/modules/k8s-deployment-provider/src/main/java/it/unimib/datai/nanofaas/modules/k8s/config/KubernetesClientConfig.java` documents kubeconfig and calls Config.autoConfigure | Preserve a documented usable path; separate required behavior from Fabric8 implementation details |
| Deployments, Services, HPA | `.../k8s/dispatch/KubernetesResourceManager.java` performs lifecycle and scaling operations | Integrate existing private Rust implementation with public provider and registry |
| EndpointSlice discovery | `.../k8s/deployment/EndpointSliceWatcher.java` installs an informer | Verify membership, dispatch ownership, recovery and shutdown in the integrated provider |
| Pod image validation and node inventory | `.../k8s/imagevalidation/KubernetesImageValidator.java` and `.../k8s/KubernetesImageInventorySource.java` use Pods and Nodes | Keep these actual module requirements in the full-port inventory |
| Exec credentials and legacy auth-provider/OIDC | Available through Fabric8 autoconfiguration; no deployment usage established by this review | No new compatibility expansion; assess native kube facilities and concrete need before further implementation |

Search covered tracked application source and configuration, with a targeted
search for auth-provider/OIDC/cloud exec commands excluding historical plans
and experiment outputs. This is not a survey of external user deployments and
does not prove these authentication modes are unused everywhere.

## Supervision correction

The prior plan made detailed Fabric8 authentication parity a prerequisite for
public-provider progress without establishing a product dependency. That is
not a sufficient acceptance rationale. Existing Java defect reports remain
valid, but discovering another library defect does not automatically create a
new critical-path porting task.

DeepSeek has been instructed to finish/report only the already assigned bounded
exec integration and not start OIDC or further Fabric8 compatibility work.
Exec remains private and unaccepted at the integration level. Its inclusion is
not justified by sunk effort; tests establish correctness, not product need.
No accepted implementation is removed or silently promoted by this checkpoint.

Next implementation planning prioritizes the public provider's registration,
resource lifecycle, endpoint dispatch and cleanup using existing components.
Review native kube reuse before adding another compatibility adapter. Any
actual removal of a promised public capability requires an explicit documented
compatibility decision; deferring OIDC work here is not a claim that the full
port or authentication support is complete. D32/D33 remain recorded corrections
if that path is implemented, rather than the next automatic assignment.

Every new library-specific task must name: the NanoFaaS caller/deployment that
needs it; the observable product contract; why native facilities are insufficient;
and its dependency, state-ownership and edge cost. Historical parity probes are
supporting evidence, not the product specification.

## Public provider follow-up

The provider now constructs its client through
`SharedTokenClient::from_bootstrap`. The selected kubeconfig context can
execute the previously reviewed credential command. The source-backed
constructor explicitly rejects a selected legacy `auth-provider`.

The pinned `kube-client` 5.2.0 already implements OIDC behind its optional
`oidc` feature. Source inspection confirms URL-safe Base64 decoding and
an i64 expiration claim for D32. With the current Rustls choices, its OIDC
refresh client uses native certificate roots and HTTPS. That is a starting
point for D33 if a deployment requires the legacy mode. Before enabling
the feature, check the contract for explicit issuer trust and refresh
fallback, along with keeping one owner of credential publication. These
are source findings. The provider does not currently enable `oidc`.
