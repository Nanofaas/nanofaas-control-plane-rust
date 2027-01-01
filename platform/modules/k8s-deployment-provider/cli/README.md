# k8s-deployment-provider

This server feature registers no CLI commands (`cli=false`). Add the
following selection to the recipe, keeping any other required modules.

```yaml
controlPlane:
  modules: [k8s-deployment-provider]
```

Select only one deployment provider. For functions in `DEPLOYMENT` mode,
check Kubernetes API access and permission to manage Deployments and
Services in the target namespace.

This selection activates the shared [managed deployment commands](../../managed-deployment/cli/README.md).

From the repository root, verify CLI ownership and run the API and server tests.

```sh
python3 scripts/check_components.py
cargo test --locked --manifest-path platform/modules/k8s-deployment-provider/Cargo.toml --features server
```
