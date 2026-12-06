//! Length framing used by the pinned ScalaCube TCP transport.
//! The connection owner supplies its deadline and closes on a framing error.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const PREFIX_BYTES: u32 = 4;
pub(super) const MAX_PAYLOAD_BYTES: u32 = 2 * 1024 * 1024 - PREFIX_BYTES;

pub(crate) async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin),
) -> io::Result<Option<Vec<u8>>> {
    let mut prefix = [0; PREFIX_BYTES as usize];
    let received = reader.read(&mut prefix).await?;
    if received == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut prefix[received..]).await?;
    let length = u32::from_be_bytes(prefix);
    if length > MAX_PAYLOAD_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "P2P frame too large",
        ));
    }
    let mut payload = vec![0; length as usize];
    reader.read_exact(&mut payload).await?;
    Ok(Some(payload))
}

pub(crate) async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    payload: &[u8],
) -> io::Result<()> {
    if payload.len() > MAX_PAYLOAD_BYTES as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "P2P frame too large",
        ));
    }
    writer.write_u32(payload.len() as u32).await?;
    writer.write_all(payload).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn java_frames() -> impl Iterator<Item = (&'static str, Vec<u8>)> {
        include_str!("../../../tools/java-oracles/p2p-cluster-envelope/wire.tsv")
            .lines()
            .map(|line| {
                let mut fields = line.split('\t');
                let name = fields.next().unwrap();
                let hex = fields.nth(2).unwrap();
                let payload = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect();
                (name, payload)
            })
    }

    #[tokio::test]
    async fn scalecube_payloads_round_trip_as_distinct_frames() {
        let (mut client, mut server) = tokio::io::duplex(16);
        let java_payloads: Vec<_> = java_frames().map(|(_, payload)| payload).collect();
        let send = async {
            for payload in &java_payloads {
                write_frame(&mut client, payload).await.unwrap();
            }
            client.shutdown().await.unwrap();
        };
        let receive = async {
            for payload in &java_payloads {
                assert_eq!(
                    read_frame(&mut server).await.unwrap().as_ref(),
                    Some(payload)
                );
            }
            assert_eq!(read_frame(&mut server).await.unwrap(), None);
        };
        tokio::join!(send, receive);

        let mut frame = Vec::new();
        write_frame(&mut frame, &java_payloads[0]).await.unwrap();
        assert_eq!(&frame[..4], &[0, 0, 0, 117]);
    }

    #[test]
    fn rust_encodes_application_messages_like_the_java_fixtures() {
        use crate::p2p_application_envelope::{ApplicationMessage, encode};

        let frames: std::collections::BTreeMap<_, _> = java_frames().collect();
        for (name, message, payload) in [
            (
                "application",
                ApplicationMessage::Request {
                    topic: "test-topic",
                    correlation: "request-1",
                },
                &[1, 2, 3][..],
            ),
            (
                "application-send",
                ApplicationMessage::Send {
                    topic: "caffè-😀"
                },
                &[][..],
            ),
        ] {
            assert_eq!(
                encode("127.0.0.1:4801", message, payload).unwrap(),
                frames[name]
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerClusterEnvelopeProbe classpath"]
    async fn exchanges_java_application_messages_over_tcp() {
        use std::{process::Command, time::Duration};

        use crate::p2p_application_envelope::{
            ApplicationMessage, InboundApplication, decode, encode,
        };

        const CLASS: &str =
            "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerClusterEnvelopeProbe";
        let classpath = std::env::var_os("NANOFAAS_JAVA_CLUSTER_PROBE_CLASSPATH")
            .expect("set the probe classpath as described in the Java oracle README");
        let frames: std::collections::BTreeMap<_, _> = java_frames().collect();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut java = Command::new("java")
            .arg("-cp")
            .arg(classpath)
            .args([
                CLASS,
                "--exchange",
                &listener.local_addr().unwrap().port().to_string(),
            ])
            .spawn()
            .unwrap();

        let exchange = tokio::time::timeout(Duration::from_secs(8), async {
            let (mut socket, _) = listener.accept().await?;
            let request = read_frame(&mut socket).await?.ok_or_else(|| {
                io::Error::new(io::ErrorKind::UnexpectedEof, "Java sent no request frame")
            })?;
            let InboundApplication::Request {
                sender,
                topic,
                correlation,
                payload,
            } = decode(&request)?
            else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected p2p.req",
                ));
            };
            if sender != "127.0.0.1:4801" || topic != "test-topic" || payload != [1, 2, 3] {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Java request header or payload changed",
                ));
            }
            let reply = encode(
                "127.0.0.1:4802",
                ApplicationMessage::Response {
                    correlation: &correlation,
                },
                &[4, 5, 6],
            )?;
            if reply != frames["application-response"] {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Rust reply differs from the Java fixture",
                ));
            }
            write_frame(&mut socket, &reply).await?;
            socket.shutdown().await?;
            Ok::<_, io::Error>(request)
        })
        .await;
        if !matches!(&exchange, Ok(Ok(_))) {
            let _ = java.kill();
        }
        let status = java.wait().unwrap();

        assert_eq!(exchange.unwrap().unwrap(), frames["application"]);
        assert!(
            status.success(),
            "Java codec rejected the application reply"
        );
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerRustJoinProbe classpath"]
    async fn java_seed_admits_and_removes_a_rust_peer_over_tcp() {
        use std::{
            process::Stdio,
            sync::Arc,
            time::{Duration, Instant},
        };

        use tokio::{
            io::{AsyncBufReadExt, BufReader},
            net::{TcpListener, TcpStream},
            process::Command,
        };

        use crate::child_process::ChildProcess;
        use crate::p2p_membership_admission::MembershipAdmission;
        use crate::p2p_membership_sync::{
            self as membership, Member, MemberStatus, MembershipRecord, MembershipSync, SyncKind,
            gossip::{self, Gossip, MembershipGossip},
            metadata::{self, MetadataEnvelope, Payload},
        };
        use crate::p2p_neighbors::{NeighborSettings, PeerTable};

        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerRustJoinProbe";
        let classpath = std::env::var_os("NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH")
            .expect("set the probe classpath as described in the Java membership oracle README");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let mut command = Command::new("java");
        command
            .args([
                "-Dreactor.netty.ioWorkerCount=2",
                "-Dio.netty.transport.noNative=true",
                "-cp",
            ])
            .arg(classpath)
            .args([CLASS, &address, "localhost"])
            .stdout(Stdio::piped());
        let mut java = ChildProcess::spawn(command).unwrap();
        let mut lines = BufReader::new(java.child().stdout.take().unwrap()).lines();

        let exchange = tokio::time::timeout(Duration::from_secs(20), async {
            let ready = lines
                .next_line()
                .await
                .unwrap()
                .expect("Java seed did not start");
            let anchor = ready.strip_prefix("READY ").expect("Java seed address");
            let local = Arc::new(Member {
                id: "rust-probe".into(),
                alias: Some("rust-probe".into()),
                address: address.clone(),
                namespace: "default".into(),
            });
            let sync = membership::encode(&MembershipSync {
                kind: SyncKind::Sync,
                sender: address.clone(),
                correlation: "rust-join".into(),
                records: vec![Arc::new(MembershipRecord {
                    member: Arc::clone(&local),
                    status: MemberStatus::Alive,
                    incarnation: 0,
                })],
            })
            .unwrap();
            let mut outbound = TcpStream::connect(anchor).await.unwrap();
            write_frame(&mut outbound, &sync).await.unwrap();

            let (mut inbound, _) = listener.accept().await.unwrap();
            let mut admission = MembershipAdmission::new(Arc::clone(&local), 4);
            let mut peers = PeerTable::new(
                NeighborSettings {
                    max_neighbors: None,
                    max_latency_ms: None,
                },
                4,
            )
            .unwrap();
            let mut acknowledged = false;
            let mut responded = false;
            while !(acknowledged && responded && peers.ping_target("java-anchor").is_some()) {
                let frame = read_frame(&mut inbound)
                    .await
                    .unwrap()
                    .expect("Java closed the transport");
                if let Ok(ack) = membership::decode(&frame) {
                    assert_eq!(ack.kind, SyncKind::Ack);
                    assert_eq!(ack.sender, anchor);
                    assert_eq!(ack.correlation, "rust-join");
                    let seed = ack
                        .records
                        .into_iter()
                        .find(|record| record.member.id == "java-anchor")
                        .expect("Java syncAck did not include the seed");
                    let request = admission
                        .request(seed, None, Instant::now())
                        .expect("Java seed did not start admission");
                    write_frame(&mut outbound, &metadata::encode(&request).unwrap())
                        .await
                        .unwrap();
                    assert!(peers.ping_target("java-anchor").is_none());
                    acknowledged = true;
                } else if let Ok(message) = metadata::decode(&frame) {
                    match &message.payload {
                        Payload::Request(target) => {
                            assert_eq!(*target, local);
                            assert_eq!(message.sender, anchor);
                            let response = metadata::encode(&MetadataEnvelope {
                                sender: address.clone(),
                                correlation: message.correlation,
                                payload: Payload::Response {
                                    member: Arc::clone(&local),
                                    bytes: vec![0xac, 0xed, 0, 5, 0x70],
                                },
                            })
                            .unwrap();
                            write_frame(&mut outbound, &response).await.unwrap();
                            responded = true;
                        }
                        Payload::Response { .. } => {
                            let peer = admission
                                .confirm(message, None, Instant::now())
                                .expect("Java metadata did not confirm the requested seed");
                            assert_eq!(peer.member.id, "java-anchor");
                            assert_eq!(peer.member.address, anchor);
                            assert!(peers.upsert(&peer.member.id, &peer.member.address));
                        }
                    }
                }
            }

            let result = lines
                .next_line()
                .await
                .unwrap()
                .expect("no Java membership event");
            assert_eq!(result, format!("ADDED {address}"));

            let leaving = gossip::encode(&MembershipGossip {
                sender: address.clone(),
                from: local.id.clone(),
                entries: vec![Gossip {
                    gossiper_id: local.id.clone(),
                    sequence: 0,
                    record: Arc::new(MembershipRecord {
                        member: local,
                        status: MemberStatus::Leaving,
                        incarnation: 1,
                    }),
                }],
            })
            .unwrap();
            write_frame(&mut outbound, &leaving).await.unwrap();
            let result = lines
                .next_line()
                .await
                .unwrap()
                .expect("no Java removal event");
            assert_eq!(result, format!("REMOVED {address}"));
            assert!(java.wait().await.unwrap().success());
        })
        .await;
        if exchange.is_err() {
            let _ = java.child().start_kill();
            let _ = java.wait().await;
        }
        exchange.expect("mixed membership probe timed out");
    }

    #[tokio::test]
    async fn framing_rejects_truncation_and_oversize() {
        for mut bytes in [&[0, 0][..], &[0, 0, 0, 2, 1][..]] {
            let error = read_frame(&mut bytes).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        }

        let prefix = (MAX_PAYLOAD_BYTES + 1).to_be_bytes();
        let error = read_frame(&mut prefix.as_slice()).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        let mut output = Vec::new();
        let oversized = vec![0; MAX_PAYLOAD_BYTES as usize + 1];
        let error = write_frame(&mut output, &oversized).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(output.is_empty());
    }
}
