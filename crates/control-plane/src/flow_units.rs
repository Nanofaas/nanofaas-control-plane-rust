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
        let residual = residual.as_float();
        Ok(Quantity {
            units,
            residual_rate: if negative { -residual } else { residual },
            solver_demand_seconds: scaled_demand,
        })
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
        let cases = include_str!("../../../tools/java-oracles/one-shot-flow-units/results.tsv");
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
}
