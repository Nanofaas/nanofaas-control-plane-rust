/// The epoch input expresses load and service demand on the same decimal grid.
pub(crate) struct FlowUnits(Decimal);

pub(crate) struct Quantity {
    pub(crate) units: u64,
    pub(crate) residual_rate: f64,
    pub(crate) solver_demand_seconds: f64,
}

const MAX_EXACT_UNITS: u128 = (1 << 53) - 1;

impl FlowUnits {
    pub(crate) fn new(quantum: f64) -> Result<Self, &'static str> {
        if !quantum.is_finite() || quantum <= 0.0 {
            return Err("positive finite q required");
        }
        Ok(Self(Decimal::from_float(quantum)))
    }

    pub(crate) fn convert(
        &self,
        rate: f64,
        demand_seconds: f64,
        exact_oracle: bool,
    ) -> Result<Quantity, &'static str> {
        if !rate.is_finite() || rate < 0.0 || !demand_seconds.is_finite() || demand_seconds <= 0.0 {
            return Err("valid load and demand required");
        }
        let load = Decimal::from_float(rate);
        let (units, residual, negative) = load.round_to_grid(self.0)?;
        if exact_oracle && residual.coefficient != 0 {
            return Err("oracle load is not on q grid");
        }
        let residual = residual.as_float();
        self.quantity(
            units,
            if negative { -residual } else { residual },
            demand_seconds,
        )
    }

    #[cfg(feature = "forecasting")]
    pub(crate) fn grid_rate(&self, units: u64) -> f64 {
        Decimal {
            coefficient: self.0.coefficient * u128::from(units),
            exponent: self.0.exponent,
        }
        .as_float()
    }

    pub(crate) fn oracle_grid(&self) -> OracleGrid<'_> {
        OracleGrid {
            grid: self,
            duration: Some(0),
            digits: [0; DIGIT_COLUMNS],
        }
    }

    fn quantity(
        &self,
        units: u64,
        residual_rate: f64,
        demand_seconds: f64,
    ) -> Result<Quantity, &'static str> {
        let demand = Decimal::from_float(demand_seconds);
        // Each coefficient has at most 17 digits, so their product fits in u128.
        let scaled_demand = Decimal {
            coefficient: demand.coefficient * self.0.coefficient,
            exponent: demand.exponent + self.0.exponent,
        }
        .as_float();
        if !scaled_demand.is_finite() || scaled_demand <= 0.0 {
            return Err("scaled demand out of range");
        }
        Ok(Quantity {
            units,
            residual_rate,
            solver_demand_seconds: scaled_demand,
        })
    }
}

// A binary64 scientific exponent is in [-324, 308]. Its coefficient has at
// most 17 digits. A total of u64::MAX nanoseconds introduces at most 20 more
// digits. The fixed columns cover every product and all carries.
const LOWEST_EXPONENT: i32 = -340;
const DIGIT_COLUMNS: usize = (308 + 37 - LOWEST_EXPONENT + 1) as usize;

/// Accumulates a covered Oracle window on the exact decimal grid. The caller
/// finishes the calculation only when the trace covers the whole query.
pub(crate) struct OracleGrid<'a> {
    grid: &'a FlowUnits,
    duration: Option<u64>,
    digits: [u128; DIGIT_COLUMNS],
}

impl OracleGrid<'_> {
    pub(crate) fn record(&mut self, rate: f64, nanos: i128) {
        let segment = u64::try_from(nanos).ok().filter(|nanos| *nanos > 0);
        self.duration = self
            .duration
            .zip(segment)
            .and_then(|(total, length)| total.checked_add(length));
        if !rate.is_finite() || rate < 0.0 {
            self.duration = None;
        }
        if let (Some(_), Some(length)) = (self.duration, segment) {
            let rate = Decimal::from_float(rate);
            let column = (rate.exponent - LOWEST_EXPONENT) as usize;
            // Across all segments, coefficient × duration is below 10^37.
            self.digits[column] += rate.coefficient * u128::from(length);
        }
    }

    pub(crate) fn finish(mut self, demand_seconds: f64) -> Result<Quantity, &'static str> {
        let duration = self
            .duration
            .filter(|duration| *duration > 0)
            .ok_or("invalid oracle window")?;
        if !demand_seconds.is_finite() || demand_seconds <= 0.0 {
            return Err("valid load and demand required");
        }
        for column in 0..self.digits.len() - 1 {
            self.digits[column + 1] += self.digits[column] / 10;
            self.digits[column] %= 10;
        }
        let quantum_column = (self.grid.0.exponent - LOWEST_EXPONENT) as usize;
        let (fraction, whole) = self.digits.split_at(quantum_column);
        let divisor = self.grid.0.coefficient * u128::from(duration);
        let mut remainder = 0;
        let mut units = 0;
        // Long division needs only the quotient up to the accepted unit limit
        // and a remainder below the divisor. Multiplying it by ten fits in u128.
        for &digit in whole.iter().rev() {
            remainder = remainder * 10 + digit;
            units = units * 10 + remainder / divisor;
            remainder %= divisor;
            if units > i64::MAX as u128 {
                return Err("flow units out of range");
            }
        }
        if units > MAX_EXACT_UNITS {
            return Err("flow units exceed exact numeric range");
        }
        if remainder != 0 || fraction.iter().any(|digit| *digit != 0) {
            return Err("oracle load is not on q grid");
        }
        self.grid.quantity(units as u64, 0.0, demand_seconds)
    }
}

#[derive(Clone, Copy)]
struct Decimal {
    coefficient: u128,
    exponent: i32,
}

impl Decimal {
    fn from_float(value: f64) -> Self {
        if value == 0.0 {
            return Self {
                coefficient: 0,
                exponent: 0,
            };
        }
        let shortest = format!("{value:e}");
        let mantissa = shortest.split_once('e').unwrap().0;
        let precision = mantissa
            .split_once('.')
            .map_or(1, |(_, digits)| digits.len());
        // Match Java's nearest decimal at the shortest precision, with ties to
        // even. Java also considers two digits when one digit round trips.
        let nearest = format!("{value:.precision$e}");
        let rendered = if nearest.parse::<f64>().unwrap() == value {
            nearest
        } else {
            shortest
        };
        let (mantissa, exponent) = rendered.split_once('e').unwrap();
        let fractional_digits = mantissa
            .split_once('.')
            .map_or(0, |(_, digits)| digits.len());
        let coefficient = mantissa
            .bytes()
            .filter(|&byte| byte != b'.')
            .fold(0, |value, digit| value * 10 + u128::from(digit - b'0'));
        Self {
            coefficient,
            exponent: exponent.parse::<i32>().unwrap() - fractional_digits as i32,
        }
    }

    fn as_float(self) -> f64 {
        if self.coefficient == 0 {
            return 0.0;
        }
        format!("{}e{}", self.coefficient, self.exponent)
            .parse()
            .unwrap()
    }

    fn scaled_coefficient(self, exponent: i32) -> Option<u128> {
        self.coefficient
            .checked_mul(10_u128.checked_pow((self.exponent - exponent) as u32)?)
    }

    fn round_to_grid(self, quantum: Self) -> Result<(u64, Self, bool), &'static str> {
        if self.coefficient == 0 {
            return Ok((0, self, false));
        }
        let exponent = self.exponent.min(quantum.exponent);
        // The unscaled coefficient has at most 17 digits. If the aligned load
        // overflows, the quotient exceeds i64::MAX. If the quantum overflows,
        // the quotient rounds to zero and the residual is the original load.
        let load = self
            .scaled_coefficient(exponent)
            .ok_or("flow units out of range")?;
        let Some(step) = quantum.scaled_coefficient(exponent) else {
            return Ok((0, self, false));
        };
        let remainder = load % step;
        let rounds_up = remainder >= step - remainder;
        let units = load / step + u128::from(rounds_up);
        if units > i64::MAX as u128 {
            return Err("flow units out of range");
        }
        if units > MAX_EXACT_UNITS {
            return Err("flow units exceed exact numeric range");
        }
        let coefficient = if rounds_up {
            step - remainder
        } else {
            remainder
        };
        Ok((
            units as u64,
            Self {
                coefficient,
                exponent,
            },
            rounds_up,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_pinned_java_flow_units() {
        let cases =
            include_str!("../../../../../tools/java-oracles/one-shot-flow-units/results.tsv");
        for line in cases.lines() {
            let fields: Vec<_> = line.split('\t').collect();
            let bits = |index: usize| u64::from_str_radix(fields[index], 16).unwrap();
            let result = FlowUnits::new(f64::from_bits(bits(1))).and_then(|converter| {
                converter.convert(
                    f64::from_bits(bits(2)),
                    f64::from_bits(bits(3)),
                    fields[4].parse().unwrap(),
                )
            });
            let actual = result.map(|value| {
                (
                    value.units,
                    value.residual_rate.to_bits(),
                    value.solver_demand_seconds.to_bits(),
                )
            });
            let expected = if fields.len() == 6 {
                Err(fields[5])
            } else {
                Ok((fields[5].parse().unwrap(), bits(6), bits(7)))
            };
            assert_eq!(actual, expected, "{}", fields[0]);
        }
    }

    #[test]
    fn oracle_grid_validates_the_exact_duration_weighted_rate() {
        let grid = FlowUnits::new(0.1).unwrap();
        let check = |segments: &[(f64, i128)], expected: Option<u64>| {
            let mut exact = grid.oracle_grid();
            for &(rate, length) in segments {
                exact.record(rate, length);
            }
            let actual = exact.finish(0.02);
            match expected {
                Some(units) => {
                    let quantity = actual.unwrap();
                    assert_eq!(quantity.units, units, "{segments:?}");
                    assert_eq!(quantity.residual_rate.to_bits(), 0);
                    assert_eq!(quantity.solver_demand_seconds, 0.002);
                }
                None => assert_eq!(
                    actual.err(),
                    Some("oracle load is not on q grid"),
                    "{segments:?}"
                ),
            }
        };
        check(&[(0.4, 1_000_000_000)], Some(4));
        check(&[(0.1, 1_000_000_000); 5], Some(1));
        check(&[(0.1, 1_000_000_000), (0.7, 1_000_000_000)], Some(4));
        check(&[(0.01, 2), (0.28, 1)], Some(1));
        check(&[(0.1, 1_000_000_000), (0.2, 1_000_000_000)], None);
        check(&[(0.30000000000000004, 1_000_000_000)], None);
        check(
            &[(0.2, 1_000_000_000), (f64::MIN_POSITIVE, 1_000_000_000)],
            None,
        );
        check(&[(0.0, i128::from(u64::MAX))], Some(0));
    }
}
