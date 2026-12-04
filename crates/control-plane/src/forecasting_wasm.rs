//! Own the bundled Holt guest and its Wasmi store. The forecasting service
//! serializes calls to this owner. Native planning retains window ownership.

use wasmi::{
    Config, Engine, Linker, Memory, Module, Store, StoreLimits, StoreLimitsBuilder, TypedFunc,
};

use crate::holt::HoltWeights;

const GUEST: &[u8] = include_bytes!("../assets/forecasting-wasm/holt-v1.wasm");
const MAX_HISTORY: usize = 100_000;
const MAX_STEPS: usize = 4_096;
const MAX_LINEAR_MEMORY: usize = 16 * 1024 * 1024;
const CALL_FUEL: u64 = 20_000_000;

type HoltGuest = TypedFunc<(i32, i32, f64, f64, f64), i32>;

pub(crate) struct WasmHolt {
    store: Store<StoreLimits>,
    memory: Memory,
    forecast: HoltGuest,
    input: usize,
    output: usize,
}

impl WasmHolt {
    pub(crate) fn new() -> Result<Self, String> {
        Self::instantiate(GUEST)
    }

    fn instantiate(bytes: &[u8]) -> Result<Self, String> {
        let engine = Engine::new(Config::default().consume_fuel(true));
        let module = Module::new(&engine, bytes).map_err(|error| error.to_string())?;
        let limits = StoreLimitsBuilder::new()
            .memory_size(MAX_LINEAR_MEMORY)
            .instances(1)
            .memories(1)
            .tables(1)
            .table_elements(16)
            .trap_on_grow_failure(true)
            .build();
        let mut store = Store::new(&engine, limits);
        store.limiter(|limits| limits);
        store
            .set_fuel(CALL_FUEL)
            .map_err(|error| error.to_string())?;
        // The empty linker deliberately passes no host imports to the guest.
        let instance = Linker::new(&engine)
            .instantiate_and_start(&mut store, &module)
            .map_err(|error| error.to_string())?;
        let mut read_export = |name| -> Result<i32, String> {
            instance
                .get_typed_func::<(), i32>(&store, name)
                .and_then(|function| function.call(&mut store, ()))
                .map_err(|error| error.to_string())
        };
        if read_export("abi_version")? != 1 {
            return Err("unsupported Holt WASM ABI".to_owned());
        }
        let input = usize::try_from(read_export("input_ptr")?)
            .map_err(|_| "invalid Holt WASM input pointer".to_owned())?;
        let output = usize::try_from(read_export("output_ptr")?)
            .map_err(|_| "invalid Holt WASM output pointer".to_owned())?;
        let memory = instance
            .get_memory(&store, "memory")
            .ok_or_else(|| "missing Holt WASM memory".to_owned())?;
        let input_end = input + 8 * MAX_HISTORY;
        let output_end = output + 8 * MAX_STEPS;
        if input % 8 != 0
            || output % 8 != 0
            || input_end.max(output_end) > memory.data(&store).len()
            || (input < output_end && output < input_end)
        {
            return Err("invalid or overlapping Holt WASM buffers".to_owned());
        }
        let forecast = instance
            .get_typed_func(&store, "forecast")
            .map_err(|error| error.to_string())?;
        Ok(Self {
            store,
            memory,
            forecast,
            input,
            output,
        })
    }

    pub(crate) fn forecast(
        &mut self,
        rates: &[f64],
        steps: usize,
        weights: HoltWeights,
    ) -> Option<Vec<f64>> {
        if !(1..=MAX_HISTORY).contains(&rates.len())
            || !(1..=MAX_STEPS).contains(&steps)
            || [weights.level, weights.trend, weights.damping]
                .iter()
                .any(|&value| !(value > 0.0 && value <= 1.0))
            || rates.iter().any(|&value| !value.is_finite() || value < 0.0)
        {
            return None;
        }
        let input =
            &mut self.memory.data_mut(&mut self.store)[self.input..self.input + 8 * rates.len()];
        for (rate, bytes) in rates.iter().zip(input.as_chunks_mut::<8>().0) {
            *bytes = rate.to_le_bytes();
        }
        self.store.set_fuel(CALL_FUEL).ok()?;
        let result = self
            .forecast
            .call(
                &mut self.store,
                (
                    rates.len() as i32,
                    steps as i32,
                    weights.level,
                    weights.trend,
                    weights.damping,
                ),
            )
            .ok()?;
        if result != 0 {
            return None;
        }
        self.memory.data(&self.store)[self.output..self.output + 8 * steps]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|&bytes| {
                let value = f64::from_le_bytes(bytes);
                (value.is_finite() && value >= 0.0).then_some(value)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;

    #[derive(Deserialize)]
    struct Vector {
        rates: Vec<f64>,
        steps: usize,
        level: f64,
        trend: f64,
        damping: f64,
        expected: Vec<f64>,
    }

    #[test]
    fn bundled_guest_matches_the_recorded_digest_and_rejects_bad_modules() {
        let manifest: serde_json::Value = serde_json::from_str(include_str!(
            "../assets/forecasting-wasm/holt-v1.manifest.json"
        ))
        .unwrap();
        let fingerprint = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, GUEST);
        let fingerprint: String = fingerprint
            .as_ref()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(manifest["sha256"], fingerprint);
        assert!(WasmHolt::instantiate(b"invalid wasm").is_err());
    }

    #[test]
    fn bundled_guest_matches_the_pinned_java_vectors() {
        let fixture = include_str!("../assets/forecasting-wasm/holt-vectors.json");
        let vectors: Vec<Vector> = serde_json::from_str(fixture).unwrap();
        let mut wasm = WasmHolt::new().unwrap();
        for case in vectors {
            let weights = HoltWeights {
                level: case.level,
                trend: case.trend,
                damping: case.damping,
            };
            assert_eq!(
                wasm.forecast(&case.rates, case.steps, weights),
                Some(case.expected)
            );
        }
    }

    #[test]
    fn guest_accepts_maximum_supported_dimensions_within_the_fuel_budget() {
        let weights = HoltWeights {
            level: 0.4,
            trend: 0.4,
            damping: 0.95,
        };
        let mut wasm = WasmHolt::new().unwrap();
        let path = wasm
            .forecast(&vec![7.0; MAX_HISTORY], MAX_STEPS, weights)
            .unwrap();
        assert_eq!(path, vec![7.0; MAX_STEPS]);
        assert!(wasm.store.get_fuel().unwrap() > 0);
        assert!(wasm.forecast(&[f64::NAN], 1, weights).is_none());
        assert!(wasm.forecast(&[7.0], MAX_STEPS + 1, weights).is_none());
    }
}
