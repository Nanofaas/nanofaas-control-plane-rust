#![allow(dead_code)]

#[path = "before.rs"]
mod before;
#[path = "after.rs"]
mod after;

use std::hint::black_box;
use std::time::Instant;

macro_rules! check {
    ($variant:ident, $endpoints:expr, $operations:expr) => {{
        let pool = $variant::ManagedReplicaPool::new();
        pool.update_backends($endpoints.clone());
        let started = Instant::now();
        for _ in 0..$operations {
            let mut lease = pool.acquire().unwrap();
            assert!(black_box(lease.mark_dispatched()));
            drop(lease);
        }
        let dispatch_ns = started.elapsed().as_nanos() / $operations;
        let started = Instant::now();
        for _ in 0..150 {
            pool.update_backends(black_box($endpoints.clone()));
        }
        let update_ns = started.elapsed().as_nanos() / 150;
        (dispatch_ns, update_ns)
    }};
}

fn main() {
    println!("endpoints,trial,build,admit_dispatch_release_ns,membership_update_ns");
    for count in [1, 16, 512, 2048] {
        let endpoints: Vec<String> = (0..count)
            .map(|index| format!("http://10.42.{}.{}/", index / 256, index % 256))
            .collect();
        for trial in 0..7 {
            let (before, after) = if trial % 2 == 0 {
                (check!(before, endpoints, 100_000), check!(after, endpoints, 100_000))
            } else {
                let after = check!(after, endpoints, 100_000);
                (check!(before, endpoints, 100_000), after)
            };
            for (name, (dispatch, update)) in [("before", before), ("after", after)] {
                println!("{count},{trial},{name},{dispatch},{update}");
            }
        }
    }
}
