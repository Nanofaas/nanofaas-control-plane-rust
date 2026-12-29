use super::*;
use std::collections::HashSet;

#[test]
fn repeated_probes_stop_at_the_limit_and_the_history_evicts_its_oldest_port() {
    let ports = HostPortAllocator::default();
    assert_eq!(ports.allocate(|| Ok(1)).unwrap(), 1);

    let mut probes = 0;
    let error = ports
        .allocate(|| {
            probes += 1;
            Ok(1)
        })
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AddrNotAvailable);
    assert_eq!(probes, MAX_PROBES);

    for port in 2..=(RECENT_PORTS as u16 + 1) {
        assert_eq!(ports.allocate(|| Ok(port)).unwrap(), port);
    }
    assert_eq!(ports.allocate(|| Ok(1)).unwrap(), 1);
    assert_eq!(ports.recent.lock().unwrap().len(), RECENT_PORTS);
}

#[test]
fn a_thousand_concurrent_loopback_draws_do_not_reuse_a_port() {
    const WORKERS: usize = 4;
    const DRAWS: usize = 1_000;
    let ports = HostPortAllocator::default();
    let allocated: HashSet<_> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..WORKERS)
            .map(|_| {
                scope.spawn(|| {
                    (0..DRAWS / WORKERS)
                        .map(|_| ports.next_port(Ipv4Addr::LOCALHOST.into()).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect()
    });
    assert_eq!(allocated.len(), DRAWS);
    assert!(!allocated.contains(&0));
}
