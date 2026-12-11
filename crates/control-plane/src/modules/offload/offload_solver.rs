//! Private one-shot local replica solver.
//!
//! Ported from the pinned Java `LocalReplicaSolver`, `LocalProblem`,
//! `LocalSolution`, `ReplicaCostDp` and `SolveLimits` sources. This module owns
//! only the pure solve: ordered integer-MiB functions, flow-grid loads that the
//! caller has already quantized, and a caller-supplied monotonic clock. It does
//! not implement the Java `FlowUnits` rate/quantization layer.
//!
//! LSP is the exact multi-choice DP with GCD memory compression. LSPr_x fixes
//! the local/offload flows and computes replicas directly. Both preserve the
//! Java tie order: a curve tries `hi` before `lo`, the DP tries replica counts
//! ascending and keeps the lowest budget on ties, and backtracking reads the
//! stored choices. Every failure status returns empty vectors; a deadline, size,
//! validation or infeasibility failure never exposes a partial plan.
//!
//! Built in one-shot compositions and in unit tests.

use crate::java_text::java_is_blank;
use std::collections::HashSet;

/// Java `LocalReplicaSolver.EPS`.
const EPS: f64 = 1e-9;

/// Largest exact integer in a Java binary64 (`2^53 - 1`).
const MAX_EXACT_INTEGER: f64 = 9_007_199_254_740_991.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Model {
    Lsp,
    LsPrX,
}

/// One function row. `load` is already on the caller's flow grid; `memory_mib`
/// is an exact integer MiB value.
#[derive(Debug, Clone)]
pub(crate) struct Function {
    pub(crate) id: String,
    pub(crate) load: f64,
    pub(crate) demand_seconds: f64,
    pub(crate) utilization: f64,
    pub(crate) memory_mib: i64,
    pub(crate) alpha: f64,
    pub(crate) delta: f64,
    pub(crate) gamma: f64,
    pub(crate) price: f64,
    pub(crate) fixed_local: f64,
    pub(crate) fixed_offload: f64,
    pub(crate) inbound: f64,
}

#[derive(Debug, Clone)]
pub(crate) struct LocalProblem {
    pub(crate) model: Model,
    pub(crate) memory_capacity_mib: i64,
    pub(crate) functions: Vec<Function>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SolveLimits {
    max_state_level_product: i64,
    max_bytes: i64,
    deadline_nanos: i64,
}

impl SolveLimits {
    /// Java `SolveLimits` canonical constructor. Invalid limits are rejected
    /// rather than clamped.
    pub(crate) fn new(
        max_state_level_product: i64,
        max_bytes: i64,
        deadline_nanos: i64,
    ) -> Option<Self> {
        if max_state_level_product < 1 || max_bytes < 1 {
            return None;
        }
        Some(Self {
            max_state_level_product,
            max_bytes,
            deadline_nanos,
        })
    }

    pub(crate) fn max_state_level_product(&self) -> i64 {
        self.max_state_level_product
    }

    pub(crate) fn max_bytes(&self) -> i64 {
        self.max_bytes
    }

    pub(crate) fn deadline_nanos(&self) -> i64 {
        self.deadline_nanos
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SolveStatus {
    Optimal,
    Infeasible,
    Unsupported,
    SizeLimit,
    Deadline,
}

impl SolveStatus {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Optimal => "OPTIMAL",
            Self::Infeasible => "INFEASIBLE",
            Self::Unsupported => "UNSUPPORTED",
            Self::SizeLimit => "SIZE_LIMIT",
            Self::Deadline => "DEADLINE",
        }
    }
}

/// A failure contains no allocation, so a deadline can never activate a partial
/// optimum. The accessors borrow the owned vectors; no caller can mutate them.
#[derive(Debug)]
pub(crate) struct LocalSolution {
    status: SolveStatus,
    local: Vec<f64>,
    offload: Vec<f64>,
    rejected: Vec<f64>,
    replicas: Vec<i32>,
    objective: f64,
    duration_nanos: i64,
    visited_states: i64,
}

impl LocalSolution {
    pub(crate) fn status(&self) -> SolveStatus {
        self.status
    }

    pub(crate) fn local(&self) -> &[f64] {
        &self.local
    }

    pub(crate) fn offload(&self) -> &[f64] {
        &self.offload
    }

    pub(crate) fn rejected(&self) -> &[f64] {
        &self.rejected
    }

    pub(crate) fn replicas(&self) -> &[i32] {
        &self.replicas
    }

    pub(crate) fn objective(&self) -> f64 {
        self.objective
    }

    pub(crate) fn duration_nanos(&self) -> i64 {
        self.duration_nanos
    }

    pub(crate) fn visited_states(&self) -> i64 {
        self.visited_states
    }
}

/// One curve point replaces Java's four parallel arrays. Cost and decision are
/// kept together so an index can never drift from the cost it belongs to.
#[derive(Debug, Clone, Copy)]
struct CurvePoint {
    cost: f64,
    local: f64,
    outbound: f64,
    rejected: f64,
}

#[derive(Debug)]
struct DpResult {
    choices: Vec<i32>,
    objective: f64,
}

/// Deadline and work counter for one solve. The clock is a plain `Fn` closure;
/// no custom trait or external dependency is involved.
struct Work<'a, C> {
    clock: &'a C,
    deadline: i64,
    visited: i64,
}

impl<'a, C: Fn() -> i64> Work<'a, C> {
    fn now(&self) -> i64 {
        (self.clock)()
    }

    /// Java `Work.checkDeadline`: signed wrapping subtraction preserves the
    /// Java `long` comparison, including `Long.MAX_VALUE` deadlines.
    fn check_deadline(&self) -> Result<(), SolveStatus> {
        if self.now().wrapping_sub(self.deadline) >= 0 {
            Err(SolveStatus::Deadline)
        } else {
            Ok(())
        }
    }
}

pub(crate) struct LocalReplicaSolver<C> {
    clock: C,
}

impl<C: Fn() -> i64> LocalReplicaSolver<C> {
    pub(crate) fn new(clock: C) -> Self {
        Self { clock }
    }

    pub(crate) fn now(&self) -> i64 {
        (self.clock)()
    }

    pub(crate) fn solve(&self, problem: &LocalProblem, limits: &SolveLimits) -> LocalSolution {
        let started = (self.clock)();
        let mut work = Work {
            clock: &self.clock,
            deadline: limits.deadline_nanos(),
            visited: 0,
        };
        match solve_inner(problem, limits, started, &mut work) {
            Ok(result) => result,
            Err(failure) => failure_solution(failure, started, &work),
        }
    }
}

/// Java's default `System.nanoTime` is monotonic. `Instant` gives the same
/// ordering without an absolute epoch; deadlines and durations only need
/// elapsed nanoseconds.
pub(crate) fn monotonic_clock() -> impl Fn() -> i64 {
    let origin = std::time::Instant::now();
    move || origin.elapsed().as_nanos() as i64
}

fn solve_inner<C: Fn() -> i64>(
    problem: &LocalProblem,
    limits: &SolveLimits,
    started: i64,
    work: &mut Work<'_, C>,
) -> Result<LocalSolution, SolveStatus> {
    work.check_deadline()?;

    // Admission check before any per-function state. Java rejects an oversized
    // function list with the same 320-byte-per-function budget.
    if problem.functions.len() as i64 > limits.max_bytes() / 320 {
        return Err(SolveStatus::SizeLimit);
    }

    validate(problem)?;

    let function_count = problem.functions.len();

    if problem.model == Model::LsPrX {
        return fixed(problem, limits, started, work);
    }

    // LSP: exact GCD compression of the integer-MiB budget.
    let mut divisor = 0i64;
    for function in &problem.functions {
        divisor = gcd(divisor, function.memory_mib);
    }
    let budget = problem.memory_capacity_mib / divisor;
    if budget >= i64::from(i32::MAX) {
        return Err(SolveStatus::SizeLimit);
    }

    // `levels` is the only per-function allocation before the full admission
    // check below. It is bounded by the function-count check above.
    let mut levels = reserve(function_count)?;
    let mut sum_levels = 0u128;
    for function in &problem.functions {
        work.check_deadline()?;
        let memory_levels = (problem.memory_capacity_mib / function.memory_mib) as f64;
        let hi = memory_levels.min((function.load / capacity(function)).ceil() + 1.0);
        if hi >= f64::from(i32::MAX) {
            return Err(SolveStatus::SizeLimit);
        }
        let level = (hi as i32) + 1;
        levels.push(level);
        sum_levels += level as u128;
    }

    // Java's byte formula admits the DP previous/next rows (16 bytes per
    // budget), the flat choices table (4 bytes per function per budget), the
    // curve points (48 bytes per level) and fixed per-function overhead. No
    // large allocation happens before both checks pass.
    // The compressed budget and each level count are below 2^31. The
    // preliminary byte bound keeps the function count below i64::MAX / 320.
    let stride = budget as u128 + 1;
    let functions = function_count as u128;
    let states = stride * sum_levels;
    let bytes = stride * (16 + 4 * functions) + 48 * sum_levels + 512 + 320 * functions;
    if states > limits.max_state_level_product() as u128 || bytes > limits.max_bytes() as u128 {
        return Err(SolveStatus::SizeLimit);
    }

    let mut curves = reserve(function_count)?;
    let mut memory = reserve(function_count)?;
    for (index, function) in problem.functions.iter().enumerate() {
        curves.push(curve(function, levels[index] as usize, work)?);
        memory.push(function.memory_mib);
    }

    let optimum = minimize(&curves, &memory, budget as usize, divisor, work)?;
    let Some(optimum) = optimum else {
        return Err(SolveStatus::Infeasible);
    };

    let mut local = reserve(function_count)?;
    let mut offload = reserve(function_count)?;
    let mut rejected = reserve(function_count)?;
    for (index, curve_points) in curves.iter().enumerate() {
        let point = curve_points[optimum.choices[index] as usize];
        local.push(point.local);
        offload.push(point.outbound);
        rejected.push(point.rejected);
    }

    work.check_deadline()?;
    let duration_nanos = work.now().wrapping_sub(started);
    let result = LocalSolution {
        status: SolveStatus::Optimal,
        local,
        offload,
        rejected,
        replicas: optimum.choices,
        objective: optimum.objective,
        duration_nanos,
        visited_states: work.visited,
    };
    // Java checks once more after constructing the result: a deadline reached
    // during publication must discard the plan.
    work.check_deadline()?;
    Ok(result)
}

fn fixed<C: Fn() -> i64>(
    problem: &LocalProblem,
    limits: &SolveLimits,
    started: i64,
    work: &mut Work<'_, C>,
) -> Result<LocalSolution, SolveStatus> {
    let function_count = problem.functions.len();
    let function_count_i64 = function_count as i64;
    let fixed_bytes = 128i64
        .checked_mul(function_count_i64)
        .and_then(|value| value.checked_add(512))
        .ok_or(SolveStatus::SizeLimit)?;
    if function_count_i64 > limits.max_state_level_product() || fixed_bytes > limits.max_bytes() {
        return Err(SolveStatus::SizeLimit);
    }

    let mut local = filled(function_count, 0.0)?;
    let mut offload = filled(function_count, 0.0)?;
    let mut rejected = filled(function_count, 0.0)?;
    let mut replicas = filled(function_count, 0i32)?;
    let mut remaining = problem.memory_capacity_mib;
    let mut objective = 0.0;

    for (index, function) in problem.functions.iter().enumerate() {
        work.check_deadline()?;
        work.visited += 1;

        if !integer(function.fixed_local)
            || function.fixed_local < 0.0
            || !integer(function.fixed_offload)
            || !integer(function.inbound)
            || function.fixed_offload < 0.0
            || function.fixed_offload > function.load
        {
            return Err(SolveStatus::Unsupported);
        }

        let local_value = function.fixed_local;
        let offload_value = function.fixed_offload;
        let rejected_value = function.load - local_value - offload_value;
        local[index] = local_value;
        offload[index] = offload_value;
        rejected[index] = rejected_value;
        if rejected_value < -EPS {
            return Err(SolveStatus::Infeasible);
        }

        let replicas_needed = (((local_value + function.inbound) / capacity(function)) - EPS)
            .ceil()
            .max(0.0);
        if replicas_needed > f64::from(i32::MAX) {
            return Err(SolveStatus::SizeLimit);
        }
        let replica_count = replicas_needed as i32;
        replicas[index] = replica_count;

        // The remaining-budget division is the admission test: it runs before
        // the subtraction, so `remaining` never becomes negative.
        if i64::from(replica_count) > remaining / function.memory_mib {
            return Err(SolveStatus::Infeasible);
        }
        remaining -= i64::from(replica_count) * function.memory_mib;

        objective += objective_value(function, local_value, offload_value, rejected_value, 0.0)?;
    }

    if !objective.is_finite() {
        return Err(SolveStatus::Unsupported);
    }

    work.check_deadline()?;
    let duration_nanos = work.now().wrapping_sub(started);
    let result = LocalSolution {
        status: SolveStatus::Optimal,
        local,
        offload,
        rejected,
        replicas,
        objective,
        duration_nanos,
        visited_states: work.visited,
    };
    work.check_deadline()?;
    Ok(result)
}

fn validate(problem: &LocalProblem) -> Result<(), SolveStatus> {
    if problem.functions.is_empty() || problem.memory_capacity_mib < 0 {
        return Err(SolveStatus::Unsupported);
    }

    let mut names = HashSet::new();
    names
        .try_reserve(problem.functions.len())
        .map_err(|_| SolveStatus::SizeLimit)?;
    for function in &problem.functions {
        if java_is_blank(&function.id) || !names.insert(function.id.as_str()) {
            return Err(SolveStatus::Unsupported);
        }
        if function.memory_mib < 1
            || function.load < 0.0
            || !integer(function.load)
            || !function.demand_seconds.is_finite()
            || function.demand_seconds <= 0.0
            || !function.utilization.is_finite()
            || function.utilization <= 0.0
            || function.utilization > 1.0
        {
            return Err(SolveStatus::Unsupported);
        }
        let capacity = capacity(function);
        if !capacity.is_finite() || capacity <= 0.0 || capacity >= 1.0 / EPS {
            return Err(SolveStatus::Unsupported);
        }
        for value in [
            function.alpha,
            function.delta,
            function.gamma,
            function.price,
            function.fixed_local,
            function.fixed_offload,
            function.inbound,
        ] {
            if !value.is_finite() || value < 0.0 {
                return Err(SolveStatus::Unsupported);
            }
        }
    }
    Ok(())
}

/// Java `integer`: finite, at most `2^53 - 1`, and equal to `Math.rint`. For a
/// finite binary64, `trunc(x) == x` is exactly the same integer test.
fn integer(value: f64) -> bool {
    value.is_finite() && value <= MAX_EXACT_INTEGER && value == value.trunc()
}

fn capacity(function: &Function) -> f64 {
    function.utilization / function.demand_seconds
}

fn gcd(mut left: i64, mut right: i64) -> i64 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left
}

fn curve<C: Fn() -> i64>(
    function: &Function,
    count: usize,
    work: &mut Work<'_, C>,
) -> Result<Vec<CurvePoint>, SolveStatus> {
    // One allocation replaces Java's four parallel arrays. The admitted 48
    // bytes per level covers this 32-byte point plus overhead.
    let mut points = filled(
        count,
        CurvePoint {
            cost: f64::INFINITY,
            local: 0.0,
            outbound: 0.0,
            rejected: 0.0,
        },
    )?;
    let capacity = capacity(function);

    for (replica_index, point) in points.iter_mut().enumerate() {
        work.check_deadline()?;
        let replica = replica_index as f64;
        let low = ((replica - 1.0) * capacity - EPS).ceil().max(0.0);
        let high = (function.load + EPS)
            .floor()
            .min((replica * capacity + EPS).floor());

        // Java tries the upper linear extremum first and only replaces it on a
        // strict improvement, which fixes the tie order.
        for local in [high, low] {
            if local < low || local > high {
                continue;
            }
            let outbound = if function.delta - function.price + function.gamma > 0.0 {
                function.load - local
            } else {
                0.0
            };
            let rejected = function.load - local - outbound;
            let candidate = objective_value(function, local, outbound, rejected, function.price)?;
            if candidate < point.cost {
                *point = CurvePoint {
                    cost: candidate,
                    local,
                    outbound,
                    rejected,
                };
            }
        }
    }

    Ok(points)
}

fn minimize<C: Fn() -> i64>(
    curves: &[Vec<CurvePoint>],
    memory: &[i64],
    budget: usize,
    divisor: i64,
    work: &mut Work<'_, C>,
) -> Result<Option<DpResult>, SolveStatus> {
    let stride = budget + 1;
    // Zero initializes every slack budget, exactly like Java's `previous`.
    let mut previous = filled(stride, 0.0)?;
    let mut next = filled(stride, f64::INFINITY)?;
    // One flat choices allocation replaces Java's per-function rows. The solve
    // byte admission already accounted for `4 * functions * (budget + 1)`.
    let choices_len = curves
        .len()
        .checked_mul(stride)
        .ok_or(SolveStatus::SizeLimit)?;
    let mut choices = filled(choices_len, -1i32)?;

    for (function_index, function_curve) in curves.iter().enumerate() {
        next.fill(f64::INFINITY);
        let weight = memory[function_index] / divisor;
        let row = function_index * stride;

        for (current_budget, next_slot) in next.iter_mut().enumerate() {
            work.check_deadline()?;
            let max_replicas =
                ((current_budget as i64) / weight).min((function_curve.len() - 1) as i64) as usize;
            for (replica_count, point) in function_curve.iter().take(max_replicas + 1).enumerate() {
                work.visited += 1;
                let prior_index =
                    (current_budget as i64 - (replica_count as i64) * weight) as usize;
                let prior = previous[prior_index];
                let candidate = prior + point.cost;
                if prior.is_finite() && point.cost.is_finite() && !candidate.is_finite() {
                    return Err(SolveStatus::Unsupported);
                }
                if candidate < *next_slot {
                    *next_slot = candidate;
                    choices[row + current_budget] = replica_count as i32;
                }
            }
        }

        std::mem::swap(&mut previous, &mut next);
    }

    let mut best = 0usize;
    for (current_budget, value) in previous.iter().enumerate().skip(1) {
        if *value < previous[best] {
            best = current_budget;
        }
    }

    if !previous[best].is_finite() {
        return Ok(None);
    }

    let objective = previous[best];
    let mut selected = filled(curves.len(), 0i32)?;
    for (function_index, selected_slot) in selected.iter_mut().enumerate().rev() {
        let choice = choices[function_index * stride + best];
        if choice < 0 {
            return Ok(None);
        }
        *selected_slot = choice;
        best = (best as i64 - i64::from(choice) * (memory[function_index] / divisor)) as usize;
    }

    work.check_deadline()?;
    Ok(Some(DpResult {
        choices: selected,
        objective,
    }))
}

/// Java `objective`: the normalized welfare cost for one candidate. A non-finite
/// cost is `UNSUPPORTED`, never an infeasible plan.
fn objective_value(
    function: &Function,
    local: f64,
    outbound: f64,
    rejected: f64,
    price: f64,
) -> Result<f64, SolveStatus> {
    let divisor = if function.load == 0.0 {
        1.0
    } else {
        function.load
    };
    let cost = -(function.alpha * local + (function.delta - price) * outbound
        - function.gamma * rejected)
        / divisor;
    if !cost.is_finite() {
        return Err(SolveStatus::Unsupported);
    }
    Ok(cost)
}

// A configured bound is an upper limit, not a reservation. Report an
// unavailable allocation with the same failure status and drop partial work.
fn reserve<T>(count: usize) -> Result<Vec<T>, SolveStatus> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| SolveStatus::SizeLimit)?;
    Ok(values)
}

fn filled<T: Copy>(count: usize, value: T) -> Result<Vec<T>, SolveStatus> {
    let mut values = reserve(count)?;
    values.resize(count, value);
    Ok(values)
}

fn failure_solution<C: Fn() -> i64>(
    status: SolveStatus,
    started: i64,
    work: &Work<'_, C>,
) -> LocalSolution {
    LocalSolution {
        status,
        local: Vec::new(),
        offload: Vec::new(),
        rejected: Vec::new(),
        replicas: Vec::new(),
        objective: f64::NAN,
        duration_nanos: work.now().wrapping_sub(started).max(0),
        visited_states: work.visited,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: &str, load: f64, memory_mib: i64) -> Function {
        Function {
            id: id.to_owned(),
            load,
            demand_seconds: 0.1,
            utilization: 1.0,
            memory_mib,
            alpha: 2.0,
            delta: 1.0,
            gamma: 0.1,
            price: 0.0,
            fixed_local: 0.0,
            fixed_offload: 0.0,
            inbound: 0.0,
        }
    }

    fn fixture_limits() -> SolveLimits {
        SolveLimits::new(2_000_000, 64 * 1024 * 1024, i64::MAX).unwrap()
    }

    #[test]
    fn frozen_python_fixtures_match_objective_and_every_decision_including_ties() {
        let fixtures: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../tools/java-oracles/one-shot-solver/results.json"
        ))
        .unwrap();
        let fixtures = fixtures.as_array().unwrap();
        assert_eq!(fixtures.len(), 80);

        let solver = LocalReplicaSolver::new(monotonic_clock());
        let limits = fixture_limits();

        for fixture in fixtures {
            let input = &fixture["input"];
            let id = input["id"].as_str().unwrap();
            let model = match input["model"].as_str().unwrap() {
                "LSP" => Model::Lsp,
                "LSPr_x" => Model::LsPrX,
                other => panic!("unknown model {other} in case {id}"),
            };
            let functions = input["functions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|function| Function {
                    id: function["id"].as_str().unwrap().to_owned(),
                    load: function["load"].as_f64().unwrap(),
                    demand_seconds: function["demandSeconds"].as_f64().unwrap(),
                    utilization: function["utilization"].as_f64().unwrap(),
                    memory_mib: function["memoryMiB"].as_i64().unwrap(),
                    alpha: function["alpha"].as_f64().unwrap(),
                    delta: function["delta"].as_f64().unwrap(),
                    gamma: function["gamma"].as_f64().unwrap(),
                    price: function["price"].as_f64().unwrap(),
                    fixed_local: function["fixedLocal"].as_f64().unwrap(),
                    fixed_offload: function["fixedOffload"].as_f64().unwrap(),
                    inbound: function["inbound"].as_f64().unwrap(),
                })
                .collect::<Vec<_>>();
            let problem = LocalProblem {
                model,
                memory_capacity_mib: input["memoryCapacityMiB"].as_i64().unwrap(),
                functions,
            };

            let result = solver.solve(&problem, &limits);
            let expected = &fixture["expected"];
            assert_eq!(
                result.status().name(),
                expected["status"].as_str().unwrap(),
                "case {id}"
            );

            if result.status() == SolveStatus::Optimal {
                assert!(
                    (result.objective() - expected["objective"].as_f64().unwrap()).abs() <= 1e-9,
                    "case {id} objective"
                );
                assert!(result.duration_nanos() >= 0, "case {id} duration");
                let expected_local = expected["local"].as_array().unwrap();
                let expected_replicas = expected["replicas"].as_array().unwrap();
                let expected_rejected = expected["rejected"].as_array().unwrap();
                let expected_offload = expected.get("offload").and_then(|value| value.as_array());
                for (index, function) in problem.functions.iter().enumerate() {
                    assert_eq!(
                        result.local()[index],
                        expected_local[index].as_f64().unwrap(),
                        "case {id} local {index}"
                    );
                    assert_eq!(
                        result.replicas()[index],
                        expected_replicas[index].as_i64().unwrap() as i32,
                        "case {id} replicas {index}"
                    );
                    assert_eq!(
                        result.rejected()[index],
                        expected_rejected[index].as_f64().unwrap(),
                        "case {id} rejected {index}"
                    );
                    if let Some(offload) = expected_offload {
                        assert_eq!(
                            result.offload()[index],
                            offload[index].as_f64().unwrap(),
                            "case {id} offload {index}"
                        );
                    } else {
                        assert_eq!(
                            result.offload()[index],
                            function.fixed_offload,
                            "case {id} offload {index}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn exact_memory_compression_and_deterministic_tie_keep_first_function() {
        let solver = LocalReplicaSolver::new(|| 0_i64);
        let problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 128,
            functions: vec![row("a", 10.0, 128), row("b", 10.0, 128)],
        };
        let result = solver.solve(&problem, &fixture_limits());
        assert_eq!(result.status(), SolveStatus::Optimal);
        assert_eq!(result.replicas(), &[1, 0][..]);
        assert_eq!(result.local(), &[10.0, 0.0][..]);
    }

    #[test]
    fn deadline_at_result_publication_cannot_return_optimal() {
        use std::cell::Cell;

        let problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 2,
            functions: vec![row("f", 10.0, 1)],
        };

        // Count every clock read in a completed solve, then place the deadline
        // exactly at the post-publication check.
        let probe = Cell::new(0i64);
        let probe_solver = LocalReplicaSolver::new(|| {
            let now = probe.get();
            probe.set(now + 1);
            now
        });
        let _ = probe_solver.solve(&problem, &fixture_limits());

        let ticks = Cell::new(0i64);
        let timed_solver = LocalReplicaSolver::new(|| {
            let now = ticks.get();
            ticks.set(now + 1);
            now
        });
        let result = timed_solver.solve(
            &problem,
            &SolveLimits::new(2_000_000, 1_000_000, probe.get() - 1).unwrap(),
        );

        assert_eq!(result.status(), SolveStatus::Deadline);
        assert!(result.local().is_empty());
        assert!(result.offload().is_empty());
        assert!(result.rejected().is_empty());
        assert!(result.replicas().is_empty());
        assert!(result.duration_nanos() >= 0);
        assert!(result.visited_states() > 0);
    }

    #[test]
    fn signed_monotonic_wrap_preserves_the_solver_deadline_boundary() {
        let problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 1,
            functions: vec![row("f", 3.0, 1)],
        };
        let deadline = i64::MAX.wrapping_add(2);
        let limits = SolveLimits::new(1_000, 10_000, deadline).unwrap();
        for (now, expected) in [
            (i64::MAX, SolveStatus::Optimal),
            (i64::MIN, SolveStatus::Optimal),
            (deadline, SolveStatus::Deadline),
            (deadline + 1, SolveStatus::Deadline),
        ] {
            let result = LocalReplicaSolver::new(|| now).solve(&problem, &limits);
            assert_eq!(result.status(), expected);
            if expected == SolveStatus::Optimal {
                assert_eq!(result.replicas(), [1]);
            } else {
                assert!(result.replicas().is_empty());
                assert!(result.local().is_empty());
            }
        }
    }

    #[test]
    fn invalid_inputs_and_limits_never_publish_a_partial_plan() {
        let solver = LocalReplicaSolver::new(|| 0_i64);

        let valid = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 10,
            functions: vec![row("f", 10.0, 1)],
        };
        let size_limited = solver.solve(&valid, &SolveLimits::new(1, 100_000, i64::MAX).unwrap());
        assert_eq!(size_limited.status(), SolveStatus::SizeLimit);
        assert!(size_limited.local().is_empty());
        assert!(size_limited.replicas().is_empty());

        let nan_load = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 10,
            functions: vec![row("f", f64::NAN, 1)],
        };
        let unsupported = solver.solve(&nan_load, &fixture_limits());
        assert_eq!(unsupported.status(), SolveStatus::Unsupported);
        assert!(unsupported.local().is_empty());
        assert!(unsupported.replicas().is_empty());
    }

    #[test]
    fn arithmetic_overflow_and_fractional_fixed_flows_do_not_publish_allocations() {
        let solver = LocalReplicaSolver::new(|| 0);
        let mut overflow = row("a", 1.0, 1);
        overflow.alpha = f64::MAX * 0.6;
        let second = Function {
            id: "b".into(),
            ..overflow.clone()
        };
        let overflow = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 2,
            functions: vec![overflow, second],
        };
        let base = row("f", 1.0, 1);
        for problem in [
            overflow,
            LocalProblem {
                model: Model::LsPrX,
                memory_capacity_mib: 1,
                functions: vec![Function {
                    fixed_offload: 0.5,
                    ..base.clone()
                }],
            },
            LocalProblem {
                model: Model::LsPrX,
                memory_capacity_mib: 1,
                functions: vec![Function {
                    inbound: 0.5,
                    ..base.clone()
                }],
            },
            LocalProblem {
                model: Model::LsPrX,
                memory_capacity_mib: 1,
                functions: vec![Function {
                    demand_seconds: 1e-12,
                    fixed_local: 1.0,
                    ..base.clone()
                }],
            },
            LocalProblem {
                model: Model::LsPrX,
                memory_capacity_mib: 1,
                functions: vec![Function {
                    demand_seconds: EPS,
                    ..base.clone()
                }],
            },
            LocalProblem {
                model: Model::LsPrX,
                memory_capacity_mib: 1,
                functions: vec![Function {
                    utilization: 2.0,
                    ..base
                }],
            },
        ] {
            let answer = solver.solve(&problem, &fixture_limits());
            assert_eq!(answer.status(), SolveStatus::Unsupported, "{problem:?}");
            assert!(answer.replicas().is_empty());
            assert!(answer.local().is_empty());
        }
    }

    #[test]
    fn byte_and_work_limits_are_inclusive_and_reject_before_dp() {
        let solver = LocalReplicaSolver::new(|| 0);
        let problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 2,
            functions: vec![row("f", 10.0, 1)],
        };
        // Three budget cells and three curve levels, with one function.
        for (states, bytes, expected) in [
            (9, 1036, SolveStatus::Optimal),
            (8, 1036, SolveStatus::SizeLimit),
            (9, 1035, SolveStatus::SizeLimit),
        ] {
            let result = solver.solve(
                &problem,
                &SolveLimits::new(states, bytes, i64::MAX).unwrap(),
            );
            assert_eq!(result.status(), expected);
            if expected == SolveStatus::SizeLimit {
                assert_eq!(result.visited_states(), 0);
                assert!(result.replicas().is_empty());
            }
        }
        assert!(matches!(
            reserve::<u8>(usize::MAX),
            Err(SolveStatus::SizeLimit)
        ));
    }

    #[test]
    fn deadline_during_dp_discards_completed_rows() {
        use std::cell::Cell;
        let tick = Cell::new(0);
        let solver = LocalReplicaSolver::new(|| {
            let now = tick.get();
            tick.set(now + 1);
            now
        });
        let problem = LocalProblem {
            model: Model::Lsp,
            memory_capacity_mib: 100,
            functions: vec![row("a", 100.0, 1), row("b", 100.0, 1)],
        };
        let result = solver.solve(
            &problem,
            &SolveLimits::new(2_000_000, 1_000_000, 35).unwrap(),
        );
        assert_eq!(result.status(), SolveStatus::Deadline);
        assert!(result.replicas().is_empty());
        assert!(result.visited_states() > 0);
    }
}
