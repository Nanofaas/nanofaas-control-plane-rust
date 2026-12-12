use nanofaas_build_metadata::api::{BaseImages, Build, BuildMetadata, Runtime};
use serde_json::{Value, json};

#[test]
fn api_types_keep_every_nullable_java_compatible_field() {
    let value = serde_json::to_value(BuildMetadata {
        version: None,
        revision: None,
        dirty: None,
        modules: None,
        build: Build {
            r#type: "rust".into(),
            variant: None,
            optimization: None,
            base_images: BaseImages {
                builder: None,
                runtime: None,
            },
        },
        runtime: Runtime {
            architecture: None,
            kernel_version: None,
            java_version: None,
            vm: None,
            garbage_collectors: None,
        },
    })
    .unwrap();
    assert_eq!(value["build"]["type"], "rust");
    for key in ["version", "revision", "dirty", "modules"] {
        assert_eq!(value[key], Value::Null, "{key}");
    }
    assert_eq!(
        value["build"]["baseImages"],
        json!({"builder": null, "runtime": null})
    );
    for key in [
        "architecture",
        "kernelVersion",
        "javaVersion",
        "vm",
        "garbageCollectors",
    ] {
        assert_eq!(value["runtime"][key], Value::Null, "{key}");
    }
}
