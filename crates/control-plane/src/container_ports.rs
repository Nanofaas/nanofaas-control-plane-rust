use std::collections::VecDeque;
use std::io;
use std::net::{IpAddr, TcpListener};
use std::sync::Mutex;

const RECENT_PORTS: usize = 1024;
const MAX_PROBES: usize = 100;

/// Share one allocator across deployments that publish on the local runtime.
/// The probe closes before the daemon binds, so an unrelated process can
/// still claim the port. Remembering recent results prevents reuse during
/// concurrent starts, within the same bound as the Java allocator.
#[derive(Default)]
pub(crate) struct HostPortAllocator {
    recent: Mutex<VecDeque<u16>>,
}

impl HostPortAllocator {
    pub(crate) fn next_port(&self, bind_host: IpAddr) -> io::Result<u16> {
        self.allocate(|| Ok(TcpListener::bind((bind_host, 0))?.local_addr()?.port()))
    }

    fn allocate(&self, mut probe: impl FnMut() -> io::Result<u16>) -> io::Result<u16> {
        let mut recent = self
            .recent
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for _ in 0..MAX_PROBES {
            let port = probe()?;
            if recent.contains(&port) {
                continue;
            }
            if recent.len() == RECENT_PORTS {
                recent.pop_front();
            }
            recent.push_back(port);
            return Ok(port);
        }
        Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "ephemeral probes only returned recently allocated ports",
        ))
    }
}

#[cfg(test)]
mod tests {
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
    fn concurrent_loopback_probes_do_not_reuse_a_recent_port() {
        let ports = HostPortAllocator::default();
        let allocated: HashSet<_> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        (0..8)
                            .map(|_| {
                                ports
                                    .next_port(std::net::Ipv4Addr::LOCALHOST.into())
                                    .unwrap()
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|worker| worker.join().unwrap())
                .collect()
        });
        assert_eq!(allocated.len(), 32);
        assert!(!allocated.contains(&0));
    }
}
