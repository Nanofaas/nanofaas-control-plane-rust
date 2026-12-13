#![cfg(feature = "server")]
use nanofaas_offload::{api::TargetPolicy, target::resolve};
#[test]
fn forwarding_is_single_hop_and_respects_the_function_override() {
    let policy = TargetPolicy {
        enabled: true,
        already_forwarded: false,
        function_enabled: None,
        function_target: Some("  "),
        fallback_target: Some("https://cloud.example/"),
    };
    assert_eq!(resolve(policy).unwrap().1, "https://cloud.example");
    assert!(
        resolve(TargetPolicy {
            already_forwarded: true,
            ..policy
        })
        .is_none()
    );
    assert!(
        resolve(TargetPolicy {
            function_enabled: Some(false),
            ..policy
        })
        .is_none()
    );
    assert!(
        resolve(TargetPolicy {
            function_target: Some("file:///bad"),
            ..policy
        })
        .is_none()
    );
}

#[test]
fn composed_server_preserves_workload_and_profile_compatibility() {
    use nanofaas_offload::offload_workload_hash::workload_hash;
    use nanofaas_offload::service_profiles::{
        ProfileError, Purpose, ServiceProfileStore, content_hash,
    };

    let payload = r#"{"iterations":1000000,"working_set_bytes":1048576,"seed":42}"#;
    assert_eq!(
        workload_hash(serde_json::from_str(payload).unwrap()).unwrap(),
        "sha256:cc40953d6cd709774a8634ccd22f0e5cbbeae6a321c3d73f56aba08e08f86c97",
    );

    let fixture =
        include_bytes!("../../../../tools/java-oracles/one-shot-service-profiles/profile.json");
    let fingerprint = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let expected_hash = "sha256:1e312b4da225159a647c6d47705a492480f016c6e8018dc19a503018e6ac4003";
    let store = ServiceProfileStore::default();
    assert_eq!(content_hash(fixture), expected_hash);
    let original = store.replace("profile", 0, expected_hash, fixture).unwrap();
    assert_eq!(original.revision, 1);
    assert_eq!(
        store
            .compatible(
                "profile",
                fingerprint,
                Purpose::WorkflowValidation,
                false,
                ["f"]
            )
            .unwrap()
            .revision,
        original.revision,
    );
    assert!(matches!(
        store.compatible(
            "profile",
            fingerprint,
            Purpose::WorkflowValidation,
            false,
            ["other"]
        ),
        Err(ProfileError::Incompatible),
    ));
    assert!(matches!(
        store.replace("profile", 0, expected_hash, fixture),
        Err(ProfileError::RevisionConflict)
    ));
    assert_eq!(store.get("profile").unwrap().content_hash, expected_hash);
}
