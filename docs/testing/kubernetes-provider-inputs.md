# Optional Kubernetes provider: build and input contract

Status: local implementation checkpoint on 2026-12-04. This is not a public
support claim; root still verifies the actual binary API, replica behavior, SDK
contracts and release footprint. Core remains Kubernetes-free unless the
optional feature is selected.

## Build

- Cargo feature: `k8s-deployment-provider`.
- The feature enables already-locked `kube`, `k8s-openapi`, `secrecy`,
  `serde-saphyr`, `futures-util` and the `tokio/process` feature. The default
  and every other module profile keep those packages out of the normal/build
  graph; `tools/architecture-dependencies.json` and the composition tooling
  enforce the provider-only exception.
- `xtask` treats the module as implemented and allows the reviewed Kubernetes
  packages only when it is in the exact selection. Container/containerd and
  CLI/YAML packages remain forbidden in every server build.
- The build script accepts the feature; the OpenAPI document is unchanged
  because managed functions use the existing registration/invocation routes.

## Composition

`AppState::new` constructs the provider from the documented environment inputs
before binding either listener. A source/authentication failure aborts startup
with an explicit error. Test builds continue to use the private explicit
constructor, so unit tests never read a developer kubeconfig or home directory.
The provider is installed into the existing invocation shared state, the
catalog coordinator owns managed mutations, and startup recovery reconciles
saved managed records before capacity publication.

## Supported inputs

| Input | Behavior |
| --- | --- |
| `KUBECONFIG` | OS path list (colon on Unix, semicolon on Windows). Missing, non-regular, unreadable and byte-empty candidates fall through. Whitespace-only or malformed selected input fails startup. |
| `$HOME/.kube/config` | Used only when `KUBECONFIG` is absent or empty. No other home-directory discovery. |
| ServiceAccount | Fallback when no kubeconfig is selected: fixed `/var/run/secrets/kubernetes.io/serviceaccount/{token,ca.crt,namespace}` paths. |
| `KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT` | Override the default in-cluster endpoint `https://kubernetes.default.svc/` only as a pair. A non-`u16` port fails startup. |
| `POD_NAMESPACE` | Provider resource namespace fallback. |
| `nanofaas.k8s.namespace` / `NANOFAAS_K8S_NAMESPACE` | Provider resource namespace override. A raw nonblank value wins without trimming; blank falls through to `POD_NAMESPACE` then `default`. This is distinct from the kubeconfig context namespace. |
| `nanofaas.k8s.callback-url` / `NANOFAAS_K8S_CALLBACKURL` | Passed to the resource builder; Java default `http://control-plane.default.svc.cluster.local:8080/v1/internal/executions`. A blank value omits the pod `CALLBACK_URL` environment. |
| `nanofaas.registry.restore-retry-interval` / `NANOFAAS_REGISTRY_RESTORERETRYINTERVAL` | Positive duration using the existing Boot duration parser; Java default 30s. Only failed startup reconciles are retried. |

The adapter copies only these five process-environment names (`KUBECONFIG`,
`HOME`, `KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT`, `POD_NAMESPACE`).
The production `var_os` lookup and the synthetic test lookup execute the same
selection algorithm, including native path-list splitting.

## Authentication modes

Accepted by the existing bootstrap/client:

- ServiceAccount bearer token file and CA.
- Kubeconfig inline token, Basic auth, and exec credential output.
- Explicit CA bundles with static trust validation (D28).

Explicitly unsupported and failing before requests: auth-provider/OIDC
credentials, unresolved exec outcomes, missing/invalid selected contexts and
malformed kubeconfigs. OIDC parity is not a prerequisite for this provider.

## Evidence

- Feature-enabled local child-process acceptance (root): loopback kubeconfig
  with a static bearer token, `NANOFAAS_K8S_NAMESPACE=probe`, durable and
  volatile lifecycle, PATCH, GET/PUT replicas, restart and partial DELETE retry;
  invalid selected kubeconfig rejected before binding.
- Focused unit tests: `environment_tests` in `kubernetes_bootstrap` and the
  provider/startup-input feature assertions.
- Architecture: provider-only Cargo package exception plus source-boundary
  fixtures; core profiles remain Kubernetes-free.

## Not claimed

- Real-cluster behavior, OIDC/auth-provider parity, image validation or node
  inventory.
- Public module completeness, release artifact size or memory.
- SDK changes; SDKs remain untouched.
