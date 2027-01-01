# forecasting-wasm

This server feature registers no CLI commands (`cli=false`). Add the
following selection to the recipe, keeping any other required modules.

```yaml
controlPlane:
  modules: [forecasting, forecasting-wasm]
```

Select `forecasting` together with this module. The bundled Holt guest
is loaded by the forecasting service.
The server embeds the guest with Wasmi. It needs no external Wasm process.

From the repository root, verify CLI ownership and run the API and server tests.

```sh
python3 scripts/check_components.py
cargo test --locked --manifest-path platform/modules/forecasting-wasm/Cargo.toml --features server
```
