//! Proportional replica reservations for the seller's memory-only round.

pub(crate) struct MemoryDemand<'a> {
    pub(crate) function: &'a str,
    pub(crate) memory_mib: i64,
    pub(crate) current: i32,
    pub(crate) requests: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemoryError {
    InvalidMemory,
    Overcommitted,
    ReplicaLimit,
}

pub(crate) fn remaining_memory(
    mut available: i64,
    rows: impl IntoIterator<Item = (i64, i32)>,
) -> Result<i64, MemoryError> {
    if available < 0 {
        return Err(MemoryError::InvalidMemory);
    }
    for (memory_mib, replicas) in rows {
        if memory_mib <= 0 || replicas < 0 {
            return Err(MemoryError::InvalidMemory);
        }
        if i64::from(replicas) > available / memory_mib {
            return Err(MemoryError::Overcommitted);
        }
        available -= i64::from(replicas) * memory_mib;
    }
    Ok(available)
}

/// Batch equal rounds in frozen catalog order, without iterating per replica.
pub(crate) fn local_fallback_replicas(
    capacity_mib: i64,
    costs: &[i64],
) -> Result<Vec<i32>, MemoryError> {
    let mut remaining = remaining_memory(capacity_mib, costs.iter().map(|&cost| (cost, 0)))?;
    let mut replicas = vec![0_i32; costs.len()];
    loop {
        let round_cost = costs
            .iter()
            .copied()
            .filter(|&cost| cost <= remaining)
            .try_fold(0_i64, i64::checked_add)
            .ok_or(MemoryError::InvalidMemory)?;
        if round_cost == 0 {
            return Ok(replicas);
        }
        let rounds = (remaining / round_cost).max(1);
        for (&cost, replicas) in costs.iter().zip(&mut replicas) {
            if cost <= remaining / rounds {
                let extra = i32::try_from(rounds).map_err(|_| MemoryError::ReplicaLimit)?;
                *replicas = replicas
                    .checked_add(extra)
                    .ok_or(MemoryError::ReplicaLimit)?;
                remaining -= rounds * cost;
            }
        }
    }
}

/// Returns counts in the input order. The seller keeps its previous plan if
/// allocating any part of the new plan fails.
pub(crate) fn reserve_replicas(
    capacity_mib: i64,
    rows: &[MemoryDemand<'_>],
) -> Result<Vec<i32>, MemoryError> {
    let available = remaining_memory(
        capacity_mib,
        rows.iter().map(|row| (row.memory_mib, row.current)),
    )?;
    let mut replicas: Vec<_> = rows.iter().map(|row| row.current).collect();
    let total = rows
        .iter()
        .try_fold(0_u64, |count, row| {
            count.checked_add(u64::from(row.requests))
        })
        .ok_or(MemoryError::ReplicaLimit)?;
    if total == 0 {
        return Ok(replicas);
    }

    let total = i128::from(total);
    let mut remaining = available;
    let mut residual = Vec::new();
    for (index, row) in rows.iter().enumerate().filter(|(_, row)| row.requests > 0) {
        // Both products fit in i128 even at the signed MiB and total count limits.
        let share = i128::from(available) * i128::from(row.requests);
        let replica_cost = i128::from(row.memory_mib) * total;
        let extra = i32::try_from(share / replica_cost).map_err(|_| MemoryError::ReplicaLimit)?;
        replicas[index] = replicas[index]
            .checked_add(extra)
            .ok_or(MemoryError::ReplicaLimit)?;
        remaining -= i64::from(extra) * row.memory_mib;
        let deficit = share % replica_cost;
        if deficit > 0 {
            residual.push((index, deficit));
        }
    }

    // A residual allocation eliminates its deficit. Processing the ranking
    // once is equivalent to reselecting at each step as spare memory decreases.
    residual.sort_unstable_by(|&(left, left_deficit), &(right, right_deficit)| {
        right_deficit
            .cmp(&left_deficit)
            .then_with(|| rows[right].requests.cmp(&rows[left].requests))
            .then_with(|| {
                rows[left]
                    .function
                    .encode_utf16()
                    .cmp(rows[right].function.encode_utf16())
            })
    });
    for (index, _) in residual {
        let cost = rows[index].memory_mib;
        if cost <= remaining {
            replicas[index] = replicas[index]
                .checked_add(1)
                .ok_or(MemoryError::ReplicaLimit)?;
            remaining -= cost;
        }
    }
    Ok(replicas)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_fallback_batches_equal_rounds_and_respects_frozen_order() {
        assert_eq!(local_fallback_replicas(20, &[9, 4, 3]), Ok(vec![1, 2, 1]));
        assert_eq!(local_fallback_replicas(11, &[6, 4, 3]), Ok(vec![1, 1, 0]));
        assert_eq!(local_fallback_replicas(11, &[3, 4, 6]), Ok(vec![2, 1, 0]));
        assert_eq!(local_fallback_replicas(3, &[4, 5]), Ok(vec![0, 0]));
        let capacity = i64::from(i32::MAX);
        assert_eq!(local_fallback_replicas(capacity, &[1]), Ok(vec![i32::MAX]));
        assert_eq!(
            local_fallback_replicas(capacity + 1, &[1]),
            Err(MemoryError::ReplicaLimit)
        );
    }

    #[test]
    fn seller_replica_reservations_match_java() {
        let check = |label,
                     capacity,
                     names: [&str; 2],
                     memory: [i64; 2],
                     current: [i32; 2],
                     requests: [u32; 2]| {
            let figures = std::array::from_fn::<_, 2, _>(|index| MemoryDemand {
                function: names[index],
                memory_mib: memory[index],
                current: current[index],
                requests: requests[index],
            });
            let result = reserve_replicas(capacity, &figures).unwrap();
            let expected =
                include_str!("../../../../../tools/java-oracles/one-shot-auction/memory.tsv");
            let expected = expected
                .lines()
                .find(|line| line.split_once('\t').unwrap().0 == label)
                .unwrap();
            assert_eq!(format!("{label}\t{},{}", result[0], result[1]), expected);
        };
        let names = ["f0", "f1"];
        let memory = [128, 256];
        check("reference", 384, names, memory, [0, 0], [1, 1]);
        check("weighted", 640, names, memory, [0, 0], [3, 1]);
        check("already_allocated", 512, names, memory, [1, 0], [1, 1]);
        check("no_fit", 64, names, memory, [0, 0], [1, 1]);
        check(
            "utf16_tie",
            128,
            ["f-\u{e000}", "f-😀"],
            [128, 128],
            [0, 0],
            [1, 1],
        );
        check("no_requests", 512, names, memory, [1, 1], [0, 0]);
        check(
            "wide_arithmetic",
            i64::MAX,
            names,
            [i64::MAX / 4, i64::MAX / 3],
            [0, 0],
            [3, 2],
        );
    }

    #[test]
    fn invalid_existing_capacity_and_replica_overflow_reject_the_plan() {
        let existing = MemoryDemand {
            function: "f",
            memory_mib: 1,
            current: 1,
            requests: 1,
        };
        assert_eq!(
            reserve_replicas(0, &[existing]),
            Err(MemoryError::Overcommitted)
        );
        let enormous = MemoryDemand {
            function: "f",
            memory_mib: 1,
            current: 0,
            requests: 1,
        };
        assert_eq!(
            reserve_replicas(i64::MAX, &[enormous]),
            Err(MemoryError::ReplicaLimit)
        );
    }
}
