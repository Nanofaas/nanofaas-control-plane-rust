//! Numerical comparison of the native model and the bundled Wasmi guest.

use crate::forecast_model::holt;
use crate::forecasting::api::HoltWeights;

#[test]
fn wasm_holt_matches_the_deterministic_java_sweep() {
    // java.util.Random uses a 48-bit LCG, with a special path for
    // power-of-two bounds and signed-overflow rejection otherwise.
    struct JavaRandom(u64);

    impl JavaRandom {
        const MULTIPLIER: u64 = 0x5deece66d;
        const MASK: u64 = (1 << 48) - 1;

        fn bits(&mut self, count: u32) -> u64 {
            self.0 = self.0.wrapping_mul(Self::MULTIPLIER).wrapping_add(11) & Self::MASK;
            self.0 >> (48 - count)
        }

        fn below(&mut self, bound: i32) -> usize {
            if bound.count_ones() == 1 {
                return ((bound as u64 * self.bits(31)) >> 31) as usize;
            }
            loop {
                let bits = self.bits(31) as i32;
                let remainder = bits % bound;
                if (bits - remainder).wrapping_add(bound - 1) >= 0 {
                    return remainder as usize;
                }
            }
        }

        fn fraction(&mut self) -> f64 {
            let high = self.bits(26);
            let low = self.bits(27);
            ((high << 27) | low) as f64 / (1_u64 << 53) as f64
        }
    }

    let mut random = JavaRandom(JavaRandom::MULTIPLIER ^ 42);
    let mut guest = crate::forecasting_wasm::WasmHolt::new().unwrap();
    let data = include_str!("../../../../../tools/java-oracles/holt-wasm-sweep/results.tsv");
    let mut rows = data.lines().skip(1);
    for case in 0..100 {
        let history = 1 + random.below(1_000);
        let rates: Vec<_> = (0..history).map(|_| random.fraction() * 10_000.0).collect();
        let weights = HoltWeights {
            level: 0.01 + 0.99 * random.fraction(),
            trend: 0.01 + 0.99 * random.fraction(),
            damping: 0.01 + 0.99 * random.fraction(),
        };
        let steps = 1 + random.below(4_096);
        let row = rows.next().expect("Java oracle row");
        let fields: Vec<_> = row.split_ascii_whitespace().collect();
        assert_eq!(fields.len(), 10);
        for (field, actual) in fields[..3].iter().zip([case, history, steps]) {
            assert_eq!(field.parse::<usize>().unwrap(), actual, "case {case}");
        }
        for (field, actual) in
            fields[3..7]
                .iter()
                .zip([rates[0], weights.level, weights.trend, weights.damping])
        {
            assert_eq!(field.parse::<f64>().unwrap(), actual, "case {case}");
        }

        let actual = guest
            .forecast(&rates, steps, weights)
            .expect("finite guest result");
        let expected = holt(&rates, weights, steps);
        assert_eq!(actual.len(), steps, "case {case}");
        let close = |index: usize, expected: f64| {
            assert!(
                (actual[index] - expected).abs() <= 1e-9 * expected.abs().max(1.0),
                "case {case}, step {index}: guest {}, expected {expected}",
                actual[index]
            );
        };
        for (index, expected) in expected.into_iter().enumerate() {
            close(index, expected);
        }
        for (field, index) in fields[7..].iter().zip([0, steps / 2, steps - 1]) {
            close(index, field.parse().unwrap());
        }
    }
    assert!(rows.next().is_none());
}
