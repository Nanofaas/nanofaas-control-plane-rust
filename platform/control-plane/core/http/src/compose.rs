fn compose_openapi(one_shot: bool) {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    let core_path = manifest_dir.join("../core/http/api/openapi/core.json");
    println!("cargo:rerun-if-changed={}", core_path.display());
    let core = read_json(&core_path);

    let mut fragments = Vec::new();
    if env::var_os("CARGO_FEATURE_BUILD_METADATA").is_some() {
        let fragment_path =
            manifest_dir.join("../../modules/build-metadata/openapi/build-metadata.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("build-metadata".to_string(), read_json(&fragment_path)));
    }
    if env::var_os("CARGO_FEATURE_ASYNC_QUEUE").is_some() {
        let fragment_path = manifest_dir.join("../../modules/async-queue/openapi/async-queue.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("async-queue".to_string(), read_json(&fragment_path)));
    }
    if env::var_os("CARGO_FEATURE_SYNC_QUEUE").is_some() {
        let fragment_path = manifest_dir.join("../../modules/sync-queue/openapi/sync-queue.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("sync-queue".to_string(), read_json(&fragment_path)));
    }

    if env::var_os("CARGO_FEATURE_FORECASTING").is_some() {
        let fragment_path = manifest_dir.join("../../modules/forecasting/openapi/forecasting.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        let mut fragment = read_json(&fragment_path);
        if env::var_os("CARGO_FEATURE_FORECASTING_WASM").is_some() {
            let properties = &mut fragment["components"]["schemas"]["ForecastingRuntimeConfigNamespace"]
                ["properties"];
            for ids in [
                &["provider", "enum"][..],
                &["available", "items", "enum"][..],
            ] {
                let allowed = ids
                    .iter()
                    .fold(&mut *properties, |node, key| &mut node[*key]);
                allowed
                    .as_array_mut()
                    .expect("forecast provider list")
                    .push(Value::String("holt_wasm".to_owned()));
            }
        }
        fragments.push(("forecasting".to_string(), fragment));
    }

    if env::var_os("CARGO_FEATURE_RUNTIME_CONFIG").is_some() {
        let fragment_path =
            manifest_dir.join("../../modules/runtime-config/openapi/runtime-config.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("runtime-config".to_string(), read_json(&fragment_path)));
    }

    // The private membership preview does not publish the admin OpenAPI. Only
    // the public module selects the pinned fragment.
    if env::var_os("CARGO_FEATURE_P2P_DISCOVERY").is_some() {
        let fragment_path =
            manifest_dir.join("../../modules/p2p-discovery/openapi/p2p-discovery.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push(("p2p-discovery".to_string(), read_json(&fragment_path)));
    }

    // Both profiles describe the same invocation operation. The one-shot
    // fragment includes the ordinary forwarding responses and adds its API.
    let offload_fragment = if one_shot {
        Some("offload-one-shot")
    } else if env::var_os("CARGO_FEATURE_ORDINARY_OFFLOAD_PREVIEW").is_some() {
        Some("ordinary-offload")
    } else {
        None
    };
    if let Some(fragment) = offload_fragment {
        let fragment_path =
            manifest_dir.join(format!("../../modules/offload/openapi/{fragment}.json"));
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push((fragment.to_owned(), read_json(&fragment_path)));
    }

    let provider = if env::var_os("CARGO_FEATURE_K8S_DEPLOYMENT_PROVIDER").is_some() {
        Some("k8s-deployment-provider")
    } else if env::var_os("CARGO_FEATURE_CONTAINER_DEPLOYMENT_PROVIDER").is_some() {
        Some("container-deployment-provider")
    } else if env::var_os("CARGO_FEATURE_CONTAINERD_DEPLOYMENT_PROVIDER").is_some() {
        Some("containerd-deployment-provider")
    } else {
        None
    };
    if let Some(provider) = provider {
        let fragment_path = manifest_dir
            .join("../core/http/api/openapi/managed-deployment-provider.json");
        println!("cargo:rerun-if-changed={}", fragment_path.display());
        fragments.push((provider.to_owned(), read_json(&fragment_path)));
    }

    let composed = openapi_composition::compose(&core, &fragments)
        .unwrap_or_else(|error| panic!("cannot compose OpenAPI document: {error}"));
    let composed_bytes =
        serde_json::to_vec_pretty(&composed).expect("serialize composed OpenAPI document");
    fs::write(out_dir.join("openapi-composed.yaml"), composed_bytes)
        .expect("write composed OpenAPI document");
}

fn read_json(path: &Path) -> Value {
    let text = fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("{} is not valid JSON/YAML: {error}", path.display()))
}
