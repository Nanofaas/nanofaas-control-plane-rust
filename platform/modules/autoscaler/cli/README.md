# autoscaler

This server feature registers no CLI commands (`cli=false`). Add the
following selection to the recipe, keeping any other required modules.

```yaml
controlPlane:
  modules: [async-queue, autoscaler]
```

The autoscaler adjusts the replica count. Select at least one of `async-queue`
or `sync-queue`. To observe scaling, use a managed deployment provider and
a function whose minimum and maximum replica counts differ.

From the repository root, verify CLI ownership and run the API and server tests.

```sh
python3 scripts/check_components.py
cargo test --locked --manifest-path platform/modules/autoscaler/Cargo.toml --features server
```
