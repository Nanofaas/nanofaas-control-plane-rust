//! Own the bundled Holt guest and its Wasmi store. The forecasting service
//! serializes calls to this owner. Native planning retains window ownership.

pub use nanofaas_forecasting_math::HoltWeights;
use wasmi::{
    Config, Engine, Linker, Memory, Module, Store, StoreLimits, StoreLimitsBuilder, TypedFunc,
};

const GUEST: &[u8] = include_bytes!("../assets/holt-v1.wasm");
const MAX_HISTORY: usize = 100_000;
const MAX_STEPS: usize = 4_096;
const MAX_LINEAR_MEMORY: usize = 16 * 1024 * 1024;
const CALL_FUEL: u64 = 20_000_000;

type HoltGuest = TypedFunc<(i32, i32, f64, f64, f64), i32>;

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static CONSTRUCTION_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-support"))]
pub fn construction_attempts_on_this_thread() -> usize {
    CONSTRUCTION_ATTEMPTS.get()
}

#[cfg(any(test, feature = "test-support"))]
pub fn trapping_guest() -> WasmHolt {
    test_support::trapping_guest()
}

#[cfg(any(test, feature = "test-support"))]
pub fn trap_marker_written(guest: &WasmHolt) -> bool {
    test_support::trap_marker_written(guest)
}

pub struct WasmHolt {
    store: Store<StoreLimits>,
    memory: Memory,
    forecast: HoltGuest,
    input: usize,
    output: usize,
}

impl WasmHolt {
    pub fn new() -> Result<Self, String> {
        Self::instantiate(GUEST)
    }

    fn instantiate(bytes: &[u8]) -> Result<Self, String> {
        #[cfg(any(test, feature = "test-support"))]
        CONSTRUCTION_ATTEMPTS.set(CONSTRUCTION_ATTEMPTS.get() + 1);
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

    pub fn forecast(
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

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use super::*;

    pub fn trapping_guest() -> WasmHolt {
        let output = 800_000;
        let mut code = Vec::new();
        i32_const(&mut code, output);
        i32_const(&mut code, 1);
        code.extend([0x3a, 0, 0, 0]); // i32.store8, then unreachable.
        WasmHolt::instantiate(&fixture((1, 0, output), ("forecast", 1), &code))
            .expect("valid ABI for the trapping guest")
    }

    pub fn trap_marker_written(guest: &WasmHolt) -> bool {
        guest.memory.data(&guest.store)[guest.output] == 1
    }

    fn i32_const(code: &mut Vec<u8>, mut value: i32) {
        code.push(0x41);
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if (value == 0 && byte & 0x40 == 0) || (value == -1 && byte & 0x40 != 0) {
                code.push(byte);
                break;
            }
            code.push(byte | 0x80);
        }
    }

    fn fixture(
        (abi, input, output): (i32, i32, i32),
        (forecast_name, forecast_type): (&str, u8),
        forecast: &[u8],
    ) -> Vec<u8> {
        fn length(size: usize) -> u8 {
            assert!(size < 128);
            size as u8
        }
        fn section(module: &mut Vec<u8>, id: u8, bytes: &[u8]) {
            module.extend([id, length(bytes.len())]);
            module.extend_from_slice(bytes);
        }
        let mut module = b"\0asm\x01\0\0\0".to_vec();
        section(
            &mut module,
            1,
            &[
                2, 0x60, 0, 1, 0x7f, 0x60, 5, 0x7f, 0x7f, 0x7c, 0x7c, 0x7c, 1, 0x7f,
            ],
        );
        section(&mut module, 3, &[4, 0, 0, 0, forecast_type]);
        section(&mut module, 5, &[1, 1, 16, 16]);
        let mut exports = vec![5];
        for (name, kind, index) in [
            ("memory", 2, 0),
            ("abi_version", 0, 0),
            ("input_ptr", 0, 1),
            ("output_ptr", 0, 2),
            (forecast_name, 0, 3),
        ] {
            exports.push(length(name.len()));
            exports.extend_from_slice(name.as_bytes());
            exports.extend([kind, index]);
        }
        section(&mut module, 7, &exports);
        let mut functions = vec![4];
        let mut append = |ops: &[u8]| {
            functions.extend([length(ops.len() + 2), 0]);
            functions.extend_from_slice(ops);
            functions.push(0x0b);
        };
        for value in [abi, input, output] {
            let mut constant = Vec::new();
            i32_const(&mut constant, value);
            append(&constant);
        }
        append(forecast);
        section(&mut module, 10, &functions);
        module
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

    fn i32_const(code: &mut Vec<u8>, mut value: i32) {
        code.push(0x41);
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if (value == 0 && byte & 0x40 == 0) || (value == -1 && byte & 0x40 != 0) {
                code.push(byte);
                break;
            }
            code.push(byte | 0x80);
        }
    }

    fn fixture(
        (abi, input, output): (i32, i32, i32),
        (forecast_name, forecast_type): (&str, u8),
        forecast: &[u8],
    ) -> Vec<u8> {
        fn length(size: usize) -> u8 {
            assert!(size < 128, "fixture uses single-byte lengths");
            size as u8
        }
        fn section(module: &mut Vec<u8>, id: u8, bytes: &[u8]) {
            module.extend([id, length(bytes.len())]);
            module.extend_from_slice(bytes);
        }

        let mut module = b"\0asm\x01\0\0\0".to_vec();
        // Types () -> i32 and (i32, i32, f64, f64, f64) -> i32.
        section(
            &mut module,
            1,
            &[
                2, 0x60, 0, 1, 0x7f, 0x60, 5, 0x7f, 0x7f, 0x7c, 0x7c, 0x7c, 1, 0x7f,
            ],
        );
        section(&mut module, 3, &[4, 0, 0, 0, forecast_type]);
        section(&mut module, 5, &[1, 1, 16, 16]); // One fixed 16-page memory.
        let mut exports = vec![5];
        for (name, kind, index) in [
            ("memory", 2, 0),
            ("abi_version", 0, 0),
            ("input_ptr", 0, 1),
            ("output_ptr", 0, 2),
            (forecast_name, 0, 3),
        ] {
            exports.push(length(name.len()));
            exports.extend_from_slice(name.as_bytes());
            exports.extend([kind, index]);
        }
        section(&mut module, 7, &exports);
        let mut functions = vec![4];
        let mut append = |ops: &[u8]| {
            functions.extend([length(ops.len() + 2), 0]); // No locals.
            functions.extend_from_slice(ops);
            functions.push(0x0b); // End.
        };
        for value in [abi, input, output] {
            let mut constant = Vec::new();
            i32_const(&mut constant, value);
            append(&constant);
        }
        append(forecast);
        section(&mut module, 10, &functions);
        module
    }

    #[test]
    fn rejects_invalid_abi_buffers_and_forecast_exports_before_use() {
        let mut status = Vec::new();
        i32_const(&mut status, 0);
        let good = (1, 0, 800_000);
        for (name, exports, forecast) in [
            ("wrong ABI", (2, 0, 800_000), ("forecast", 1)),
            ("unaligned input", (1, 1, 800_000), ("forecast", 1)),
            ("negative input", (1, -8, 800_000), ("forecast", 1)),
            ("overlapping buffers", (1, 0, 0), ("forecast", 1)),
            ("output outside memory", (1, 0, 1_048_576), ("forecast", 1)),
            ("missing forecast", good, ("missing", 1)),
            ("wrong forecast type", good, ("forecast", 0)),
        ] {
            let bytes = fixture(exports, forecast, &status);
            assert!(
                Module::new(&Engine::default(), &bytes[..]).is_ok(),
                "{name}"
            );
            assert!(WasmHolt::instantiate(&bytes).is_err(), "{name}");
        }
        assert!(WasmHolt::instantiate(&fixture(good, ("forecast", 1), &status)).is_ok());
    }

    #[test]
    fn rejects_guest_trap_status_and_non_finite_output_and_recovers() {
        const OUTPUT: i32 = 800_000;
        fn store_output(code: &mut Vec<u8>, value: f64) {
            i32_const(code, OUTPUT);
            code.push(0x44); // f64.const
            code.extend(value.to_le_bytes());
            code.extend([0x39, 3, 0]); // f64.store, 8-byte alignment, zero offset.
        }

        let weights = HoltWeights {
            level: 1.0,
            trend: 1.0,
            damping: 1.0,
        };
        let mut nan = Vec::new();
        store_output(&mut nan, f64::NAN);
        let mut infinity = Vec::new();
        store_output(&mut infinity, f64::INFINITY);
        for (name, failure) in [
            ("trap", &[0x00][..]),                // unreachable
            ("nonzero status", &[0x41, 1, 0x0f]), // i32.const 1; return
            ("NaN", nan.as_slice()),
            ("infinity", infinity.as_slice()),
        ] {
            let mut code = Vec::new();
            store_output(&mut code, 7.0);
            // local.get 0 (history length); i32.const 1; i32.eq; if void.
            code.extend([0x20, 0, 0x41, 1, 0x46, 0x04, 0x40]);
            code.extend_from_slice(failure);
            code.push(0x0b); // End if.
            i32_const(&mut code, 0);
            let mut guest = WasmHolt::instantiate(&fixture((1, 0, OUTPUT), ("forecast", 1), &code))
                .expect("valid ABI for the failure fixture");
            assert_eq!(
                guest.forecast(&[2.0, 3.0], 1, weights),
                Some(vec![7.0]),
                "{name}"
            );
            assert_eq!(guest.forecast(&[2.0], 1, weights), None, "{name}");
            assert_eq!(
                guest.forecast(&[2.0, 3.0], 1, weights),
                Some(vec![7.0]),
                "{name}"
            );
        }
    }

    #[test]
    fn bundled_guest_matches_the_pinned_java_vectors() {
        let fixture = include_str!("../assets/holt-vectors.json");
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
        let memory_before = wasm.memory.data(&wasm.store).len();
        let path = wasm
            .forecast(&vec![7.0; MAX_HISTORY], MAX_STEPS, weights)
            .unwrap();
        assert_eq!(path, vec![7.0; MAX_STEPS]);
        assert!(wasm.store.get_fuel().unwrap() > 0);
        assert_eq!(wasm.memory.data(&wasm.store).len(), memory_before);
        for invalid_rates in [&[][..], &[f64::NAN], &[f64::INFINITY], &[-1.0]] {
            assert!(wasm.forecast(invalid_rates, 1, weights).is_none());
        }
        for invalid_steps in [0, MAX_STEPS + 1] {
            assert!(wasm.forecast(&[7.0], invalid_steps, weights).is_none());
        }
        for invalid_weights in [
            HoltWeights {
                level: 0.0,
                ..weights
            },
            HoltWeights {
                trend: 1.5,
                ..weights
            },
            HoltWeights {
                damping: f64::NAN,
                ..weights
            },
        ] {
            assert!(wasm.forecast(&[7.0], 1, invalid_weights).is_none());
        }
        assert_eq!(wasm.forecast(&[3.0], 2, weights), Some(vec![3.0; 2]));
        assert_eq!(wasm.memory.data(&wasm.store).len(), memory_before);
    }
}

#[cfg(test)]
#[test]
fn trap_occurs_after_marking_the_output_buffer() {
    let mut guest = trapping_guest();
    let weights = HoltWeights {
        level: 0.5,
        trend: 0.3,
        damping: 1.0,
    };
    assert!(!trap_marker_written(&guest));
    assert!(guest.forecast(&[1.0], 1, weights).is_none());
    assert!(trap_marker_written(&guest));
}
