//! Detached model settings. The forecasting owner publishes one complete
//! selection when a validated runtime-config transaction commits.

use super::api::{ForecastProvider, ForecastSelection, HoltWeights};

impl ForecastSelection {
    pub fn new(provider: ForecastProvider, holt: HoltWeights, ari_order: usize) -> Self {
        Self {
            provider,
            holt,
            ari_order,
        }
    }
}

#[cfg(feature = "runtime-config")]
use serde_json::{Map, Value, json};

#[cfg(feature = "runtime-config")]
const PROVIDERS: [(&str, ForecastProvider); 4 + cfg!(feature = "forecasting-wasm") as usize] = [
    ("ewma", ForecastProvider::Ewma),
    ("oracle", ForecastProvider::Oracle),
    ("holt", ForecastProvider::Holt),
    ("ari", ForecastProvider::Ari),
    #[cfg(feature = "forecasting-wasm")]
    ("holt_wasm", ForecastProvider::HoltWasm),
];

#[cfg(feature = "runtime-config")]
impl ForecastSelection {
    pub(super) fn snapshot(self) -> Value {
        let provider = PROVIDERS
            .iter()
            .find_map(|&(id, provider)| (provider == self.provider).then_some(id))
            .expect("every supported forecast provider has an id");
        json!({
            "provider": provider,
            "available": PROVIDERS.map(|(id, _)| id),
            "holtLevel": self.holt.level,
            "holtTrend": self.holt.trend,
            "holtDamping": self.holt.damping,
            "ariOrder": self.ari_order,
            "persistence": "restart",
        })
    }

    pub(super) fn apply_patch(
        mut self,
        patch: &Map<String, Value>,
        history: usize,
        parse_positive_integer: impl Fn(&Value) -> Option<i64>,
    ) -> Result<Self, Vec<String>> {
        if patch.is_empty() {
            return Err(vec!["forecasting patch must not be empty".into()]);
        }
        let editable = [
            "provider",
            "holtLevel",
            "holtTrend",
            "holtDamping",
            "ariOrder",
        ];
        if patch.keys().any(|key| !editable.contains(&key.as_str())) {
            return Err(vec!["forecasting patch contains unsupported keys".into()]);
        }

        let mut errors = Vec::new();
        if let Some(value) = patch.get("provider") {
            match PROVIDERS
                .iter()
                .find(|&&(id, _)| value.as_str() == Some(id))
            {
                Some((_, provider)) => self.provider = *provider,
                None => errors.push("provider must be one of the available providers".into()),
            }
        }
        for (key, weight) in [
            ("holtLevel", &mut self.holt.level),
            ("holtTrend", &mut self.holt.trend),
            ("holtDamping", &mut self.holt.damping),
        ] {
            if let Some(value) = patch.get(key) {
                match value.as_f64() {
                    Some(value) if value > 0.0 && value <= 1.0 => *weight = value,
                    _ => errors.push(format!("{key} must be a number in (0, 1]")),
                }
            }
        }
        if let Some(value) = patch.get("ariOrder") {
            let maximum = 64.min(history.saturating_sub(2) / 2);
            let order = parse_positive_integer(value).and_then(|value| usize::try_from(value).ok());
            match order {
                Some(order) if order <= maximum => self.ari_order = order,
                _ => errors.push(format!("ariOrder must be an integer in [1, {maximum}]")),
            }
        }
        if errors.is_empty() {
            Ok(self)
        } else {
            Err(errors)
        }
    }
}
