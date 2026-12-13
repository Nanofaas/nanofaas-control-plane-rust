use nanofaas_forecasting_wasm::server::{HoltWeights, WasmHolt};

#[test]
fn holt_update_matches_shared_vector() {
    let weights = HoltWeights {
        level: 0.5,
        trend: 0.25,
        damping: 0.5,
    };
    assert_eq!(weights.update(10.0, 2.0, 15.0), (13.0, 1.5));
}

#[test]
fn bundled_model_forecasts_and_rejects_invalid_inputs() {
    let weights = HoltWeights {
        level: 0.4,
        trend: 0.4,
        damping: 0.95,
    };
    let mut model = WasmHolt::new().unwrap();
    assert_eq!(model.forecast(&[7.0; 8], 4, weights), Some(vec![7.0; 4]));
    assert!(model.forecast(&[f64::NAN], 4, weights).is_none());
    assert!(model.forecast(&[1.0], 0, weights).is_none());
}

#[test]
fn bundled_model_matches_its_pinned_digest() {
    let guest = include_bytes!("../assets/holt-v1.wasm");
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../assets/holt-v1.manifest.json")).unwrap();
    let fingerprint = ring::digest::digest(&ring::digest::SHA256, guest);
    let fingerprint = fingerprint
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(manifest["sha256"], fingerprint);
}
