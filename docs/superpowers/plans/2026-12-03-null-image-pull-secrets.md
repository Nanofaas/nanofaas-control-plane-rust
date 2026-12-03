# Nullable image pull secrets implementation plan

> **For agentic workers:** Use executing-plans for this bounded assignment. DeepSeek implements via the authorized launcher; Codex reviews independently. Routine implementation is delegated by the user.

**Goal:** Preserve Java-compatible null elements in imagePullSecrets through API/CLI/catalog, while skipping them only when constructing Kubernetes Pod references.

**Architecture:** Use standard `Option<Vec<Option<String>>>` for this field across the existing protocol, resolved model and CLI. Preserve ordering, duplicates, blank strings and null positions in saved/returned configuration. The builder filters null entries, then applies its existing Java blank/trim rules. No custom deserializer, dependency or SDK change.

**Spec:** Existing port design and private builder review; original FunctionSpec List<String> and KubernetesDeploymentBuilder null filter at 8a681ff4. Root also ran original KubernetesSerialization binding: absent/null -> null, empty -> [], [null,"","  secret  ","secret",null] preserved. This mapper observation is not a full Spring HTTP proof. Recorded at /tmp/nanofaas-image-pull-binding-root.

**Review focus:** absent/null/empty distinctions; null positions and duplicate strings preserved; invalid objects/arrays rejected; CLI JSON/YAML passes same values; persisted records survive reload; builder skips null only at resource conversion. No unrelated Jackson coercion expansion.

### Task: preserve nullable list elements end to end

Files: protocol/src/lib.rs and focused protocol tests; control-plane/src/resolve.rs, src/kubernetes_resources.rs, tests/support/kubernetes_resources.rs; CLI src/spec.rs and appropriate focused tests; existing catalog/API test files as needed. No manifest/dependency/SDK changes.

- [x] Add failing null-element binding and roundtrip tests, CLI JSON/YAML cases and catalog/API preservation tests before the type change.
- [x] Change only image_pull_secrets fields to the standard nullable-element representation; adapt callers/test fixtures.
- [x] Remove the fixture adapter's filtering/binding-gap workaround. All 59 original rows must use their exact recorded null elements and compare original output. Keep explicit fixture coverage assertions.
- [x] Builder filters null, then existing Java blank/trim handling; stored model retains originals.
- [x] Run workspace tests, standalone core tests, fmt/clippy locked/offline; compare normal core dependency tree with 3493f3e baseline; SDK hashes unchanged.
- [x] Root reviews and verifies independently, updates compatibility evidence and roadmap, commits.

This does not enable DEPLOYMENT, normalize deployment scaling or implement D23. Those remain M4 work. It closes the identified binding gap without changing normal string-only inputs or SDKs.

Root verification: workspace899/3 ignored, isolated core786/1, fmt/clippy clean, five process cases plus environment-order regression and five rejected malformed inputs. SDK262 unchanged. See review and testing receipt.
