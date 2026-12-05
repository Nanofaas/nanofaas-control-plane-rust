//! Extract the endpoint from the CNI result of an owned attachment.

use std::{io, net::IpAddr, path::Path};

use serde_json::Value;

/// Pick the first address attached to the task. An IP without an interface
/// index applies to the whole CNI result. The caller guarantees that the
/// result belongs to this task and network attachment.
pub fn first_task_address(
    result: &Value,
    netns: &Path,
    interface: &str,
) -> io::Result<Option<IpAddr>> {
    let Some(ips) = result.get("ips").filter(|ips| !ips.is_null()) else {
        return Ok(None);
    };
    let ips = ips.as_array().ok_or_else(invalid_attachment)?;
    for ip in ips {
        if let Some(index) = ip.get("interface").filter(|index| !index.is_null()) {
            let index = index
                .as_u64()
                .and_then(|index| usize::try_from(index).ok())
                .ok_or_else(invalid_attachment)?;
            let device = result
                .get("interfaces")
                .and_then(Value::as_array)
                .and_then(|interfaces| interfaces.get(index))
                .ok_or_else(invalid_attachment)?;
            let name = device.get("name").and_then(Value::as_str);
            let sandbox = device.get("sandbox").and_then(Value::as_str).map(Path::new);
            if name != Some(interface) || sandbox != Some(netns) {
                continue;
            }
        }
        let (address, prefix) = ip
            .get("address")
            .and_then(Value::as_str)
            .and_then(|cidr| cidr.split_once('/'))
            .ok_or_else(invalid_attachment)?;
        let address: IpAddr = address.parse().map_err(|_| invalid_attachment())?;
        let bits = if address.is_ipv4() { 32 } else { 128 };
        if !prefix.parse::<u8>().is_ok_and(|prefix| prefix <= bits) {
            return Err(invalid_attachment());
        }
        return Ok(Some(address));
    }
    Ok(None)
}

fn invalid_attachment() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid CNI address result")
}
