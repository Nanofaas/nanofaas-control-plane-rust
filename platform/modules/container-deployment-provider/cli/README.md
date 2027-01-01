# container-deployment-provider

This server feature registers no CLI commands (`cli=false`). Add the
following selection to the recipe, keeping any other required modules.

```yaml
controlPlane:
  modules: [container-deployment-provider]
```

Select only one deployment provider. For functions in `DEPLOYMENT` mode,
make the Docker daemon reachable by the control plane and grant its process
access to the daemon socket. Check that the daemon can pull the function image.

This selection activates the shared [managed deployment commands](../../managed-deployment/cli/README.md).

From the repository root, verify CLI ownership and run the API and server tests.

```sh
python3 scripts/check_components.py
cargo test --locked --manifest-path platform/modules/container-deployment-provider/Cargo.toml --features server
```
