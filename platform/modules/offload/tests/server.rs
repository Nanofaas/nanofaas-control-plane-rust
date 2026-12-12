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
