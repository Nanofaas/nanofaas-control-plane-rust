use std::error::Error;
use std::path::Path;
use std::time::Duration;

use containerd_client::services::v1::{GetRequest, ListContainersRequest};
use containerd_client::tonic::{Code, Request, metadata::AsciiMetadataValue};
use nanofaas_containerd_transport_probe::connect_version;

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
mod tests {
    use super::*;
    use axum::{
        Router,
        body::{Body, Bytes},
        http::{HeaderMap, Response},
        routing::post,
    };
    use containerd_client::services::v1::{
        Container, GetResponse, ListContainersResponse, VersionResponse,
    };
    use containerd_client::types::v1::{Process, Status};
    use prost::Message;
    use tokio::net::UnixListener;

    fn grpc(status: Code, message: Option<impl Message>) -> Response<Body> {
        let body = message.map_or_else(Vec::new, |message| {
            let encoded = message.encode_to_vec();
            let mut frame = vec![0];
            frame.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            frame.extend_from_slice(&encoded);
            frame
        });
        Response::builder()
            .header("content-type", "application/grpc")
            .header("grpc-status", (status as i32).to_string())
            .body(Body::from(body))
            .unwrap()
    }

    fn namespace(headers: &HeaderMap) -> &str {
        let ns = headers["containerd-namespace"].to_str().unwrap();
        assert!(headers.contains_key("grpc-timeout"));
        ns
    }

    #[tokio::test]
    async fn unix_grpc_keeps_namespaces_and_distinguishes_task_absence_from_failure() {
        let app = Router::new()
            .route(
                "/containerd.services.version.v1.Version/Version",
                post(|headers: HeaderMap| async move {
                    let name = namespace(&headers);
                    if name == "probe-stalled" {
                        std::future::pending::<()>().await;
                    }
                    assert!(matches!(name, "probe-a" | "probe-b" | "probe-c"));
                    grpc(
                        Code::Ok,
                        Some(VersionResponse {
                            version: "fixture".into(),
                            ..Default::default()
                        }),
                    )
                }),
            )
            .route(
                "/containerd.services.containers.v1.Containers/List",
                post(|headers: HeaderMap| async move {
                    let id = namespace(&headers);
                    grpc(
                        Code::Ok,
                        Some(ListContainersResponse {
                            containers: vec![Container {
                                id: id.into(),
                                ..Default::default()
                            }],
                        }),
                    )
                }),
            )
            .route(
                "/containerd.services.tasks.v1.Tasks/Get",
                post(|headers: HeaderMap, body: Bytes| async move {
                    let id = namespace(&headers);
                    let request = GetRequest::decode(&body[5..]).unwrap();
                    assert_eq!(request.container_id, id);
                    if id == "probe-a" {
                        grpc(
                            Code::Ok,
                            Some(GetResponse {
                                process: Some(Process {
                                    status: Status::Running as i32,
                                    pid: 123,
                                    ..Default::default()
                                }),
                            }),
                        )
                    } else if id == "probe-b" {
                        grpc(Code::Unavailable, None::<GetResponse>)
                    } else {
                        grpc(Code::NotFound, None::<GetResponse>)
                    }
                }),
            );
        let socket = std::env::temp_dir().join(format!(
            "nanofaas-containerd-transport-{}.sock",
            std::process::id()
        ));
        let listener = UnixListener::bind(&socket).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let (version, found) = inspect(&socket, "probe-a").await.unwrap();
        assert_eq!(version, "fixture");
        assert_eq!(
            found,
            [ContainerObservation {
                id: "probe-a".into(),
                running: true,
                pid: Some(123)
            }]
        );
        let error = inspect(&socket, "probe-b").await.unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<containerd_client::tonic::Status>()
                .unwrap()
                .code(),
            Code::Unavailable
        );
        let (_, found) = inspect(&socket, "probe-c").await.unwrap();
        assert_eq!(
            found,
            [ContainerObservation {
                id: "probe-c".into(),
                running: false,
                pid: None
            }]
        );
        let stalled = tokio::time::timeout(
            Duration::from_secs(2),
            connect_version(
                &socket,
                &"probe-stalled".parse().unwrap(),
                Duration::from_millis(100),
            ),
        )
        .await
        .expect("startup has its own deadline");
        assert_eq!(stalled.err().unwrap().code(), Code::DeadlineExceeded);

        server.abort();
        let _ = server.await;
        std::fs::remove_file(socket).unwrap();
    }
}
