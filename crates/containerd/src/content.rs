//! Read one declared-size image blob from the containerd content store.

use std::{fmt, time::Duration};

use containerd_client::{
    Client,
    services::v1::ReadContentRequest,
    tonic::{Code, metadata::AsciiMetadataValue},
};

#[derive(Debug)]
pub enum ContentError {
    InvalidNamespace,
    InvalidDigest,
    InvalidSize,
    TooLarge,
    InvalidTimeout,
    NonContiguousOffset,
    UnexpectedBytes,
    ShortRead,
    Rpc(Code),
}

impl fmt::Display for ContentError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidNamespace => out.write_str("containerd content read requires a namespace"),
            Self::InvalidDigest => {
                out.write_str("containerd content read requires a lowercase SHA-256 digest")
            }
            Self::InvalidSize => {
                out.write_str("containerd content read requires a positive declared size")
            }
            Self::TooLarge => {
                out.write_str("containerd content blob exceeds the caller's byte limit")
            }
            Self::InvalidTimeout => out.write_str("invalid containerd RPC timeout"),
            Self::NonContiguousOffset => {
                out.write_str("containerd content stream offsets are not contiguous")
            }
            Self::UnexpectedBytes => {
                out.write_str("containerd content stream exceeds the declared size")
            }
            Self::ShortRead => {
                out.write_str("containerd content stream ended before the declared size")
            }
            Self::Rpc(code) => write!(out, "containerd content read failed ({code})"),
        }
    }
}

impl std::error::Error for ContentError {}

/// The daemon owns store integrity; the caller supplies the descriptor size and
/// its byte cap. One local deadline covers the RPC and its whole stream.
pub async fn read_image_blob(
    client: &Client,
    namespace: &AsciiMetadataValue,
    digest: &str,
    size: i64,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Vec<u8>, ContentError> {
    if namespace.is_empty() {
        return Err(ContentError::InvalidNamespace);
    }
    if !crate::is_sha256(digest) {
        return Err(ContentError::InvalidDigest);
    }
    let expected = usize::try_from(size).map_err(|_| ContentError::InvalidSize)?;
    if expected == 0 {
        return Err(ContentError::InvalidSize);
    }
    if expected > max_bytes {
        return Err(ContentError::TooLarge);
    }
    let request = crate::request(
        namespace,
        ReadContentRequest {
            digest: digest.to_owned(),
            offset: 0,
            size,
        },
        timeout,
    )
    .ok_or(ContentError::InvalidTimeout)?;

    tokio::time::timeout(timeout, async {
        let mut stream = client
            .content()
            .read(request)
            .await
            .map_err(|status| ContentError::Rpc(status.code()))?
            .into_inner();
        let mut blob = Vec::with_capacity(expected);
        while let Some(message) = stream
            .message()
            .await
            .map_err(|status| ContentError::Rpc(status.code()))?
        {
            let offset =
                usize::try_from(message.offset).map_err(|_| ContentError::NonContiguousOffset)?;
            if offset != blob.len() {
                return Err(ContentError::NonContiguousOffset);
            }
            if message.data.len() > expected - blob.len() {
                return Err(ContentError::UnexpectedBytes);
            }
            blob.extend_from_slice(&message.data);
        }
        if blob.len() != expected {
            return Err(ContentError::ShortRead);
        }
        Ok(blob)
    })
    .await
    .map_err(|_| ContentError::Rpc(Code::DeadlineExceeded))?
}

#[cfg(test)]
mod tests {
    use std::{path::PathBuf, time::Duration};

    use axum::{
        Router,
        body::{Body, Bytes},
        http::{HeaderMap, Response},
        routing::post,
    };
    use containerd_client::{
        Client,
        services::v1::{ReadContentRequest, ReadContentResponse},
        tonic::metadata::AsciiMetadataValue,
    };
    use prost::Message;
    use tokio::{net::UnixListener, task::JoinHandle};

    use super::{ContentError, read_image_blob};

    const READ: &str = "/containerd.services.content.v1.Content/Read";

    fn frame(message: ReadContentResponse) -> Vec<u8> {
        let encoded = message.encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
        frame.extend_from_slice(&encoded);
        frame
    }

    fn response(messages: Vec<ReadContentResponse>) -> Response<Body> {
        let body = messages.into_iter().flat_map(frame).collect::<Vec<_>>();
        Response::builder()
            .header("content-type", "application/grpc")
            .header("grpc-status", "0")
            .body(Body::from(body))
            .unwrap()
    }

    async fn serve() -> (Client, PathBuf, JoinHandle<()>) {
        let app = Router::new().route(
            READ,
            post(|headers: HeaderMap, body: Bytes| async move {
                assert_eq!(headers["containerd-namespace"], "edge");
                assert!(headers.contains_key("grpc-timeout"));
                let request = ReadContentRequest::decode(&body[5..]).unwrap();
                assert_eq!(request.offset, 0);
                let chunk = |offset, data: &[u8]| ReadContentResponse {
                    offset,
                    data: data.to_vec(),
                };
                match request.digest.as_bytes().last().copied() {
                    Some(b'a') => {
                        assert_eq!(request.size, 6);
                        response(vec![chunk(0, b"abc"), chunk(3, b"def")])
                    }
                    Some(b'b') => response(vec![chunk(0, b"abc"), chunk(4, b"def")]),
                    Some(b'c') => response(vec![chunk(0, b"abc")]),
                    Some(b'd') => {
                        assert_eq!(request.size, 4);
                        response(vec![chunk(0, b"abcde")])
                    }
                    _ => panic!("unexpected content digest"),
                }
            }),
        );
        let path =
            std::env::temp_dir().join(format!("nanofaas-content-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (Client::from_path(&path).await.unwrap(), path, server)
    }

    #[tokio::test]
    async fn reads_contiguous_stream_and_rejects_malformed_declarations() {
        let (client, path, server) = serve().await;
        let namespace: AsciiMetadataValue = "edge".parse().unwrap();
        let digest = |character: &str| format!("sha256:{}", character.repeat(64));
        let timeout = Duration::from_secs(2);
        let read = async |digest: &str, size, max_bytes, timeout| {
            read_image_blob(&client, &namespace, digest, size, max_bytes, timeout).await
        };

        assert_eq!(read(&digest("a"), 6, 6, timeout).await.unwrap(), b"abcdef");
        assert!(matches!(
            read(&digest("b"), 6, 6, timeout).await,
            Err(ContentError::NonContiguousOffset)
        ));
        assert!(matches!(
            read(&digest("c"), 6, 6, timeout).await,
            Err(ContentError::ShortRead)
        ));
        assert!(matches!(
            read(&digest("d"), 4, 4, timeout).await,
            Err(ContentError::UnexpectedBytes)
        ));
        assert!(matches!(
            read(&digest("a"), 6, 5, timeout).await,
            Err(ContentError::TooLarge)
        ));
        assert!(matches!(
            read(&digest("a"), 0, 6, timeout).await,
            Err(ContentError::InvalidSize)
        ));
        assert!(matches!(
            read(&digest("a"), 6, 6, Duration::ZERO).await,
            Err(ContentError::InvalidTimeout)
        ));
        assert!(matches!(
            read(&format!("sha256:{}", "A".repeat(64)), 6, 6, timeout).await,
            Err(ContentError::InvalidDigest)
        ));
        assert!(matches!(
            read_image_blob(
                &client,
                &AsciiMetadataValue::from_static(""),
                &digest("a"),
                6,
                6,
                timeout
            )
            .await,
            Err(ContentError::InvalidNamespace)
        ));

        server.abort();
        let _ = server.await;
        std::fs::remove_file(path).unwrap();
    }
}
