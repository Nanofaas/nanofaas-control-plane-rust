//! Detached model settings. The forecasting owner publishes one complete
//! selection when a validated runtime-config transaction commits.

use crate::config::{ForecastProvider, ForecastingConfig};

#[derive(Clone, Copy)]
pub(crate) struct ForecastSelection {
    pub(crate) provider: ForecastProvider,
    pub(crate) holt_level: f64,
    pub(crate) holt_trend: f64,
    pub(crate) holt_damping: f64,
    pub(crate) ari_order: usize,
}

impl ForecastSelection {
    pub(crate) fn from_config(config: &ForecastingConfig) -> Self {
        Self {
            provider: config.provider,
            holt_level: config.holt_level,
            holt_trend: config.holt_trend,
            holt_damping: config.holt_damping,
            ari_order: config.ari_order,
        }
    }
}

#[cfg(feature = "runtime-config")]
use serde_json::{Map, Value, json};

#[cfg(feature = "runtime-config")]
const PROVIDERS: [(&str, ForecastProvider); 4] = [
    ("ewma", ForecastProvider::Ewma),
    ("oracle", ForecastProvider::Oracle),
    ("holt", ForecastProvider::Holt),
    ("ari", ForecastProvider::Ari),
];

#[cfg(feature = "runtime-config")]
impl ForecastSelection {
    pub(crate) fn snapshot(self) -> Value {
        let provider = PROVIDERS
            .iter()
            .find_map(|&(id, provider)| (provider == self.provider).then_some(id))
            .expect("every supported forecast provider has an id");
        json!({
            "provider": provider,
            "available": PROVIDERS.map(|(id, _)| id),
            "holtLevel": self.holt_level,
            "holtTrend": self.holt_trend,
            "holtDamping": self.holt_damping,
            "ariOrder": self.ari_order,
            "persistence": "restart",
        })
    }

    pub(crate) fn apply_patch(
        mut self,
        patch: &Map<String, Value>,
        history: usize,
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
            ("holtLevel", &mut self.holt_level),
            ("holtTrend", &mut self.holt_trend),
            ("holtDamping", &mut self.holt_damping),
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
            let order = crate::spring_number::positive_json_integer(value)
                .and_then(|value| usize::try_from(value).ok());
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
