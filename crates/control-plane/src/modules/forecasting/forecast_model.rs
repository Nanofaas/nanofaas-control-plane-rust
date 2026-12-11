//! Native trend estimates over an already detached history of complete windows.
//! Window storage, clocks and publication belong to the calling forecast source.

use crate::forecasting::holt::HoltWeights;

const MAX_STEPS: i128 = 4_096;
const CAP_WINDOWS: usize = 60;

#[derive(Debug, Clone, Copy)]
pub(crate) enum TrendModel {
    Holt(HoltWeights),
    Ari(usize),
}

/// Query offsets are relative to the beginning of the first incomplete window.
pub(crate) fn estimate(
    rates: &[f64],
    model: TrendModel,
    window_nanos: u64,
    from: i128,
    until: i128,
) -> Option<f64> {
    estimate_path(
        rates,
        window_nanos,
        from,
        until,
        |rates, steps| match model {
            TrendModel::Holt(weights) => Some(holt(rates, weights, steps)),
            TrendModel::Ari(order) if (1..=64).contains(&order) => Some(ari(rates, order, steps)),
            TrendModel::Ari(_) => None,
        },
    )
}

/// The host owns the horizon and weighted interval, independent of how each
/// step is calculated.
pub(crate) fn estimate_path(
    rates: &[f64],
    window_nanos: u64,
    from: i128,
    until: i128,
    forecast: impl FnOnce(&[f64], usize) -> Option<Vec<f64>>,
) -> Option<f64> {
    let length = until.checked_sub(from)?;
    if rates.is_empty() || window_nanos == 0 || length <= 0 {
        return None;
    }
    let window = i128::from(window_nanos);
    let steps = until.div_euclid(window) + i128::from(until.rem_euclid(window) != 0);
    let steps = steps.clamp(1, MAX_STEPS) as usize;
    let path = forecast(rates, steps)?;
    if path.len() != steps {
        return None;
    }
    let mut total = 0.0;
    for (index, rate) in path.into_iter().enumerate() {
        let start = if index == 0 {
            from
        } else {
            from.max(index as i128 * window)
        };
        let end = if index + 1 == steps {
            until
        } else {
            until.min((index + 1) as i128 * window)
        };
        if end > start {
            total += (end - start) as f64 * rate;
        }
    }
    let mean = total / length as f64;
    mean.is_finite().then_some(mean)
}

fn holt(rates: &[f64], weights: HoltWeights, steps: usize) -> Vec<f64> {
    let mut level = rates[0];
    let mut trend = 0.0;
    for &rate in &rates[1..] {
        (level, trend) = weights.update(level, trend, rate);
    }
    let mut damped = 0.0;
    let mut factor = 1.0;
    (0..steps)
        .map(|_| {
            factor *= weights.damping;
            damped += factor;
            let forecast = level + damped * trend;
            if forecast <= 0.0 { 0.0 } else { forecast }
        })
        .collect()
}

fn ari(rates: &[f64], order: usize, steps: usize) -> Vec<f64> {
    let mut level = rates[rates.len() - 1];
    if rates.len() < 2 * order + 2 {
        return vec![level; steps];
    }
    let changes: Vec<_> = rates.windows(2).map(|pair| pair[1] - pair[0]).collect();
    let Some(coefficients) = fit(&changes, order) else {
        return vec![level; steps];
    };
    let recent = &rates[rates.len().saturating_sub(CAP_WINDOWS)..];
    let cap = 2.0 * recent.iter().copied().fold(0.0, f64::max);
    let mut lags: Vec<_> = changes.iter().rev().take(order).copied().collect();
    (0..steps)
        .map(|_| {
            let mut change = coefficients[0];
            for (&coefficient, &lag) in coefficients[1..].iter().zip(&lags) {
                change += coefficient * lag;
            }
            let next = (level + change).clamp(0.0, cap);
            lags.copy_within(..order - 1, 1);
            lags[0] = next - level;
            level = next;
            level
        })
        .collect()
}

fn fit(changes: &[f64], order: usize) -> Option<Vec<f64>> {
    let width = order + 1;
    let mut system = vec![vec![0.0; width + 1]; width];
    let mut predictors = vec![1.0; width];
    for window in changes.windows(width) {
        let (target, history) = window.split_last().expect("nonempty regression window");
        for (lag, change) in predictors[1..].iter_mut().zip(history.iter().rev()) {
            *lag = *change;
        }
        for (equation, &weight) in system.iter_mut().zip(&predictors) {
            let (response, weights) = equation.split_last_mut().expect("nonempty equation");
            for (term, &input) in weights.iter_mut().zip(&predictors) {
                *term += weight * input;
            }
            *response += weight * target;
        }
    }
    let largest = system
        .iter()
        .enumerate()
        .map(|(index, row)| row[index])
        .fold(0.0, f64::max);
    for (index, row) in system.iter_mut().enumerate() {
        row[index] += 1e-9 * (1.0 + largest);
    }
    solve(system).filter(|weights| weights.iter().all(|value| value.is_finite()))
}

/// Gaussian elimination with partial pivoting on the augmented equations.
fn solve(mut system: Vec<Vec<f64>>) -> Option<Vec<f64>> {
    let width = system.len();
    for column in 0..width {
        let mut pivot = column;
        for row in column + 1..width {
            if system[row][column].abs() > system[pivot][column].abs() {
                pivot = row;
            }
        }
        system.swap(column, pivot);
        let (upper, lower) = system.split_at_mut(column + 1);
        let equation = &upper[column];
        let diagonal = equation[column];
        if diagonal == 0.0 {
            return None;
        }
        for row in lower {
            let factor = row[column] / diagonal;
            for (term, &pivot) in row[column..].iter_mut().zip(&equation[column..]) {
                *term -= factor * pivot;
            }
        }
    }
    let mut solution = vec![0.0; width];
    for row in (0..width).rev() {
        let mut residual = system[row][width];
        for (&weight, &value) in system[row][row + 1..width].iter().zip(&solution[row + 1..]) {
            residual -= weight * value;
        }
        solution[row] = residual / system[row][row];
    }
    Some(solution)
}

#[cfg(all(test, feature = "forecasting-wasm"))]
#[path = "../../../tests/support/forecasting_holt_sweep.rs"]
mod holt_wasm_parity;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_models_match_the_original_java_oracle() {
        let rates = [1.0, 2.0, 3.0, 4.0];
        let holt = TrendModel::Holt(HoltWeights {
            level: 1.0,
            trend: 1.0,
            damping: 1.0,
        });
        let damped = TrendModel::Holt(HoltWeights {
            level: 1.0,
            trend: 1.0,
            damping: 0.5,
        });
        let ari = TrendModel::Ari(1);
        let fixtures =
            include_str!("../../../../../tools/java-oracles/forecasting-native-models/results.tsv");
        let cases: [(&str, &[f64], TrendModel, i128, i128); 9] = [
            ("holt_full", &rates, holt, 0, 20),
            ("holt_mid", &rates, holt, 5, 15),
            ("holt_later", &rates, holt, 12, 20),
            ("holt_past", &rates, holt, -5, 15),
            ("holt_damped", &rates, damped, 0, 20),
            ("holt_last_step", &[1.0, 2.0], holt, 50_000, 60_000),
            ("ari_short", &[1.0, 2.0, 3.0], ari, 0, 20),
            (
                "ari_ramp",
                &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0],
                ari,
                0,
                20,
            ),
            ("ari_cap", &[1.0, 2.0, 4.0, 8.0, 16.0], ari, 0, 30),
        ];
        assert_eq!(fixtures.lines().count(), cases.len());
        for ((case, rates, model, from, until), fixture) in cases.into_iter().zip(fixtures.lines())
        {
            let (name, expected) = fixture.split_once('\t').unwrap();
            assert_eq!(name, case);
            assert_eq!(
                estimate(rates, model, 10, from, until),
                Some(expected.parse().unwrap()),
                "{case}"
            );
        }
    }

    #[test]
    fn forecast_refuses_missing_history_and_invalid_intervals() {
        let model = TrendModel::Holt(HoltWeights {
            level: 1.0,
            trend: 1.0,
            damping: 1.0,
        });
        assert_eq!(estimate(&[], model, 10, 0, 10), None);
        assert_eq!(estimate(&[0.0], model, 10, 10, 10), None);
    }
}
