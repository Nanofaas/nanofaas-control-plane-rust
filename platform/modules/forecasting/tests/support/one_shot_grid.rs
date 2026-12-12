//! Cross-module integration of the oracle and the offload grid.
use crate::forecast_oracle::*;
use crate::forecasting::api::OracleStatus;
use std::time::Duration;
const SECOND: i128 = NANOS_PER_SECOND;
const START: i128 = 1_796_000_000 * SECOND;
const MAX_AGE_SECONDS: u64 = 600;

fn secs(value: i128) -> i128 {
    value * SECOND
}

fn store() -> OracleForecastStore {
    OracleForecastStore::new(Duration::from_secs(MAX_AGE_SECONDS)).unwrap()
}

fn row(function: &str, generation: u64, start: i128, end: i128, rate: f64) -> OracleEntry {
    OracleEntry {
        function: function.into(),
        generation,
        start,
        end,
        rate,
        unit: UNIT.into(),
    }
}

fn trace(revision: u64, produced_at: i128, entries: Vec<OracleEntry>) -> OracleTrace {
    OracleTrace {
        schema_version: 1,
        node_id: "edge".into(),
        revision,
        provider: PROVIDER.into(),
        produced_at,
        entries,
    }
}

fn query<'a>(
    node_id: &'a str,
    function: &'a str,
    generation: u64,
    start: i128,
    end: i128,
) -> OracleQuery<'a> {
    OracleQuery::new(node_id, function, generation, start, end).unwrap()
}

#[test]
fn one_shot_grid_uses_complete_clipped_oracle_segments() {
    let store = store();
    let start = START + secs(1);
    let end = START + secs(3);
    let query = query("edge", "f", 1, start, end);
    let rows = vec![
        row("f", 1, START, start + SECOND, 0.1),
        row("f", 1, start + SECOND, end + SECOND, 0.7),
    ];
    store.replace(0, trace(1, START, rows)).unwrap();
    let grid = crate::flow_units::FlowUnits::new(0.1).unwrap();
    let mut exact = grid.oracle_grid();
    let approximate = store.forecast(&query, START);
    assert_eq!(approximate.rate, Some(0.39999999999999997));
    assert!(grid.convert(approximate.rate.unwrap(), 1.0, true).is_err());
    let revision = store.visit_segments(&query, START, |rate, nanos| exact.record(rate, nanos));
    assert_eq!(revision, Ok((1, START)));
    assert_eq!(exact.finish(1.0).unwrap().units, 4);

    let gap = vec![
        row("f", 1, START, start + SECOND, 0.1),
        row("f", 1, start + SECOND + 1, end + SECOND, 0.7),
    ];
    store.replace(1, trace(2, START, gap)).unwrap();
    let result = store.visit_segments(&query, START, |_, _| {});
    assert_eq!(result.unwrap_err().status, OracleStatus::Missing);
    let stale = store.visit_segments(&query, START + secs(601), |_, _| {
        panic!("a stale trace has no segments")
    });
    assert_eq!(stale.unwrap_err().status, OracleStatus::Stale);
}
