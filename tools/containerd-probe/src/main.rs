use std::error::Error;
use std::path::Path;
use std::time::Duration;

use containerd_client::services::v1::{GetRequest, ListContainersRequest};
use containerd_client::tonic::{Code, Request, metadata::AsciiMetadataValue};
use nanofaas_containerd::api::connect_version;

const RPC_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
struct ContainerObservation {
    id: String,
    running: bool,
    pid: Option<u32>,
}

fn request<T>(namespace: &AsciiMetadataValue, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("containerd-namespace", namespace.clone());
    request.set_timeout(RPC_TIMEOUT);
    request
}

async fn inspect(
    socket: &Path,
    namespace: &str,
) -> Result<(String, Vec<ContainerObservation>), Box<dyn Error>> {
    let namespace = namespace.parse::<AsciiMetadataValue>()?;
    let (client, version) = connect_version(socket, &namespace, RPC_TIMEOUT).await?;
    let containers = client
        .containers()
        .list(request(
            &namespace,
            ListContainersRequest {
                filters: Vec::new(),
            },
        ))
        .await?
        .into_inner()
        .containers;

    let mut membership = Vec::new();
    for container in containers {
        let task = client
            .tasks()
            .get(request(
                &namespace,
                GetRequest {
                    container_id: container.id.clone(),
                    exec_id: String::new(),
                },
            ))
            .await;
        let (running, pid) = match task {
            Ok(reply) => {
                let process = reply
                    .into_inner()
                    .process
                    .ok_or("task response has no process")?;
                (
                    process.status == containerd_client::types::v1::Status::Running as i32,
                    Some(process.pid),
                )
            }
            Err(error) if error.code() == Code::NotFound => (false, None),
            Err(error) => return Err(error.into()),
        };
        membership.push(ContainerObservation {
            id: container.id,
            running,
            pid,
        });
    }
    Ok((version, membership))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let (socket, namespace, json) = match args.as_slice() {
        [socket, namespace] => (socket, namespace, false),
        [socket, namespace, format] if format == "--json" => (socket, namespace, true),
        _ => return Err("usage: probe <socket> <namespace> [--json]".into()),
    };
    let (version, membership) = inspect(
        Path::new(socket),
        namespace.to_str().ok_or("invalid namespace")?,
    )
    .await?;
    if json {
        println!(
            "{}",
            serde_json::json!({"version": version, "containers": membership})
        );
    } else {
        let existing: Vec<_> = membership
            .iter()
            .map(|member| (&member.id, member.running))
            .collect();
        println!("{version} {existing:?}");
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/cli/contract.rs"]
mod tests;
