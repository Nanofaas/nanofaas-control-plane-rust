use std::collections::VecDeque;
use std::io;
use std::net::{AddrParseError, IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::sync::Mutex;

const RECENT_PORTS: usize = 1024;
const MAX_PROBES: usize = 100;
pub const FUNCTION_PORT: u16 = 8080;

/// Adapters receive an IP resolved by startup. Empty input defaults to loopback.
pub fn parse_bind_ip(host: Option<&str>) -> Result<IpAddr, AddrParseError> {
    match host.filter(|host| !host.is_empty()) {
        Some(host) => host.parse(),
        None => Ok(Ipv4Addr::LOCALHOST.into()),
    }
}

/// Dispatch from a wildcard publication uses loopback on the same address family.
pub fn host_url(ip: IpAddr, port: u16) -> String {
    let ip = match ip {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    format!("http://{}", SocketAddr::new(ip, port))
}

/// Share one allocator across deployments that publish on the local runtime.
/// The probe closes before the daemon binds, so an unrelated process can
/// still claim the port. Remembering recent results prevents reuse during
/// concurrent starts, within the same bound as the Java allocator.
#[derive(Default)]
pub struct HostPortAllocator {
    recent: Mutex<VecDeque<u16>>,
}

impl HostPortAllocator {
    pub fn next_port(&self, bind_host: IpAddr) -> io::Result<u16> {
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
#[path = "../tests/container_ports.rs"]
mod tests;
