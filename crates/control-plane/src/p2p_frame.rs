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

    fn start_java_membership_probe(
        class: &str,
        args: &[&str],
    ) -> crate::child_process::ChildProcess {
        use std::process::Stdio;

        use tokio::process::Command;

        let classpath = std::env::var_os("NANOFAAS_JAVA_MEMBERSHIP_PROBE_CLASSPATH")
            .expect("set the probe classpath as described in the Java membership oracle README");
        let mut command = Command::new("java");
        command
            .args([
                "-Dreactor.netty.ioWorkerCount=2",
                "-Dio.netty.transport.noNative=true",
                "-cp",
            ])
            .arg(classpath)
            .arg(class)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        crate::child_process::ChildProcess::spawn(command).unwrap()
    }

    fn membership_probe_member(id: &str) -> crate::p2p_membership_sync::Member {
        crate::p2p_membership_sync::Member {
            id: id.into(),
            alias: Some(id.into()),
            address: String::new(),
            namespace: "default".into(),
        }
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerRustJoinProbe classpath"]
    async fn java_seed_admits_and_removes_a_rust_peer_over_tcp() {
        use std::{sync::Arc, time::Duration};

        use tokio::io::{AsyncBufReadExt, BufReader};

        use crate::p2p_membership_service::MembershipService;
        use crate::p2p_membership_sync::{
            Member, MemberStatus, MembershipRecord,
            gossip::{self, Gossip, MembershipGossip},
        };
        use crate::p2p_transport;

        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerRustJoinProbe";
        let mut java = start_java_membership_probe(CLASS, &["", "localhost"]);
        let mut lines = BufReader::new(java.child().stdout.take().unwrap()).lines();

        let exchange = tokio::time::timeout(Duration::from_secs(20), async {
            let ready = lines
                .next_line()
                .await
                .unwrap()
                .expect("Java seed did not start");
            let anchor = ready.strip_prefix("READY ").expect("Java seed address");
            let local = membership_probe_member("rust-probe");
            let service = MembershipService::start(
                "127.0.0.1:0".parse().unwrap(),
                local.clone(),
                vec![anchor.into()],
                4,
            )
            .await
            .unwrap();
            let address = service.address().to_string();

            let mut members = service.subscribe();
            {
                let peers = members
                    .wait_for(|peers| peers.iter().any(|peer| peer.id == "java-anchor"))
                    .await
                    .unwrap();
                assert_eq!(peers[0].address, anchor);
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
                        member: Arc::new(Member {
                            address: address.clone(),
                            ..local
                        }),
                        status: MemberStatus::Leaving,
                        incarnation: 1,
                    }),
                }],
            })
            .unwrap();
            p2p_transport::send(anchor, &leaving).await.unwrap();
            let result = lines
                .next_line()
                .await
                .unwrap()
                .expect("no Java removal event");
            assert_eq!(result, format!("REMOVED {address}"));
            assert!(java.wait().await.unwrap().success());
            service.close().await.unwrap();
        })
        .await;
        if exchange.is_err() {
            let _ = java.child().start_kill();
            let _ = java.wait().await;
        }
        exchange.expect("mixed membership probe timed out");
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerJavaJoinProbe classpath"]
    async fn rust_seed_admits_a_joining_java_peer_over_tcp() {
        use std::time::Duration;

        use tokio::io::{AsyncBufReadExt, BufReader};

        use crate::p2p_membership_service::MembershipService;

        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerJavaJoinProbe";
        let service = MembershipService::start(
            "127.0.0.1:0".parse().unwrap(),
            membership_probe_member("rust-seed"),
            Vec::new(),
            4,
        )
        .await
        .unwrap();
        let address = service.address().to_string();
        let mut java = start_java_membership_probe(CLASS, &[&address]);
        let mut output = BufReader::new(java.child().stdout.take().unwrap()).lines();

        let exchange = tokio::time::timeout(Duration::from_secs(22), async {
            let mut members = service.subscribe();
            {
                let peers = members
                    .wait_for(|peers| peers.iter().any(|peer| peer.id == "java-joining"))
                    .await
                    .unwrap();
                assert!(peers[0].address.starts_with("localhost:"));
            }
            let result = output
                .next_line()
                .await
                .unwrap()
                .expect("Java did not admit Rust seed");
            assert_eq!(result, format!("ADDED {address}"));
            assert!(java.wait().await.unwrap().success());
        })
        .await;
        if exchange.is_err() {
            let _ = java.child().start_kill();
            let _ = java.wait().await;
        }
        service.close().await.unwrap();
        exchange.expect("Java joining Rust seed timed out");
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerDirectPingWireProbe classpath"]
    async fn java_failure_detector_receives_rust_acknowledgements_over_tcp() {
        use std::time::Duration;

        use tokio::io::{AsyncBufReadExt, BufReader};

        use crate::p2p_membership_service::MembershipService;

        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerDirectPingWireProbe";
        let service = MembershipService::start(
            "127.0.0.1:0".parse().unwrap(),
            membership_probe_member("rust-seed"),
            Vec::new(),
            4,
        )
        .await
        .unwrap();
        let address = service.address().to_string();
        let mut java = start_java_membership_probe(CLASS, &["EXCHANGE", &address]);
        let mut output = BufReader::new(java.child().stdout.take().unwrap()).lines();

        let exchange = tokio::time::timeout(Duration::from_secs(8), async {
            assert_eq!(
                output.next_line().await.unwrap().as_deref(),
                Some("DEST_OK")
            );
            assert_eq!(
                output.next_line().await.unwrap().as_deref(),
                Some("DEST_GONE")
            );
            assert_eq!(
                output.next_line().await.unwrap().as_deref(),
                Some("RELAY_OK")
            );
            assert!(java.wait().await.unwrap().success());
        })
        .await;
        if exchange.is_err() {
            let _ = java.child().start_kill();
            let _ = java.wait().await;
        }
        service.close().await.unwrap();
        exchange.expect("Java detector probe timed out");
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerLateSeedProbe classpath"]
    async fn rust_rediscovers_a_late_java_seed_over_tcp() {
        use std::time::Duration;

        use tokio::io::{AsyncBufReadExt, BufReader};

        use crate::p2p_membership_service::MembershipService;

        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerLateSeedProbe";
        let bind = "127.0.0.1:0".parse().unwrap();
        let mut initial_listener = crate::p2p_transport::PeerTransport::bind(bind, 1)
            .await
            .unwrap();
        let seed_address = initial_listener.address();
        let joining = MembershipService::start(
            bind,
            membership_probe_member("rust-joining"),
            vec![seed_address.to_string()],
            2,
        )
        .await
        .unwrap();

        let initial_sync = tokio::time::timeout(Duration::from_secs(2), initial_listener.receive())
            .await
            .expect("startup must attempt its configured seed")
            .unwrap();
        let initial_sync = crate::p2p_membership_sync::decode(&initial_sync).unwrap();
        assert_eq!(
            initial_sync.kind,
            crate::p2p_membership_sync::SyncKind::Sync
        );
        initial_listener.close().await.unwrap();

        let joining_address = joining.address().to_string();
        let mut java = start_java_membership_probe(
            CLASS,
            &[&seed_address.port().to_string(), &joining_address],
        );
        let mut stdout = BufReader::new(java.child().stdout.take().unwrap()).lines();
        let observation = tokio::time::timeout(Duration::from_secs(10), async {
            assert_eq!(
                stdout.next_line().await.unwrap(),
                Some(format!("READY {seed_address}"))
            );
            let mut members = joining.subscribe();
            let peers = members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "java-late-seed"))
                .await
                .unwrap();
            assert_eq!(peers[0].address, seed_address.to_string());
            assert_eq!(
                stdout.next_line().await.unwrap(),
                Some(format!("ADDED {joining_address}"))
            );
        })
        .await;

        let _ = java.child().start_kill();
        let _ = java.wait().await;
        joining.close().await.unwrap();
        observation.expect("periodic membership sync did not discover the late Java seed");
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerJavaJoinProbe classpath"]
    async fn rust_seed_observes_java_graceful_departure_over_tcp() {
        use std::time::Duration;

        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        use crate::p2p_membership_service::MembershipService;

        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerJavaJoinProbe";
        let service = MembershipService::start(
            "127.0.0.1:0".parse().unwrap(),
            membership_probe_member("rust-seed"),
            Vec::new(),
            4,
        )
        .await
        .unwrap();
        let address = service.address().to_string();
        let mut java = start_java_membership_probe(CLASS, &[&address, "leave"]);
        let mut stdout = BufReader::new(java.child().stdout.take().unwrap()).lines();
        let mut stdin = java.child().stdin.take().unwrap();

        let mut members = service.subscribe();
        let ready = tokio::time::timeout(Duration::from_secs(8), async {
            assert_eq!(
                stdout.next_line().await.unwrap(),
                Some(format!("ADDED {address}"))
            );
            members
                .wait_for(|peers| peers.iter().any(|peer| peer.id == "java-joining"))
                .await
                .unwrap();
        })
        .await;
        let departure = if ready.is_ok() {
            stdin.write_all(&[1]).await.unwrap();
            Some(
                tokio::time::timeout(
                    Duration::from_secs(5),
                    members.wait_for(|peers| peers.is_empty()),
                )
                .await,
            )
        } else {
            None
        };
        drop(stdin);

        let _ = java.child().start_kill();
        let _ = java.wait().await;
        service.close().await.unwrap();
        ready.expect("Java peer did not join");
        departure
            .expect("Java peer was not ready")
            .expect("Java peer stayed visible after announcing departure")
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires JDK 25 and the locally compiled PeerJavaJoinProbe classpath"]
    async fn rust_seed_removes_a_failed_java_peer_over_tcp() {
        use std::time::Duration;

        use tokio::io::{AsyncBufReadExt, BufReader};

        use crate::p2p_membership_service::MembershipService;

        const CLASS: &str = "it.unimib.datai.nanofaas.modules.p2pdiscovery.PeerJavaJoinProbe";
        let service = MembershipService::start(
            "127.0.0.1:0".parse().unwrap(),
            membership_probe_member("rust-seed"),
            Vec::new(),
            4,
        )
        .await
        .unwrap();
        let address = service.address().to_string();
        let mut java = start_java_membership_probe(CLASS, &[&address, "hold"]);
        let mut output = BufReader::new(java.child().stdout.take().unwrap()).lines();

        let observation = tokio::time::timeout(Duration::from_secs(26), async {
            let mut members = service.subscribe();
            {
                let peers = members
                    .wait_for(|peers| peers.iter().any(|peer| peer.id == "java-joining"))
                    .await
                    .unwrap();
                assert!(peers[0].address.starts_with("localhost:"));
            }
            assert_eq!(
                output.next_line().await.unwrap(),
                Some(format!("ADDED {address}"))
            );
            java.child().start_kill().unwrap();
            assert!(!java.wait().await.unwrap().success());

            assert!(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    members.wait_for(|peers| peers.is_empty())
                )
                .await
                .is_err(),
                "Java peer should remain visible during suspicion"
            );
            let peers = members.wait_for(|peers| peers.is_empty()).await.unwrap();
            assert!(peers.is_empty());
        })
        .await;
        if observation.is_err() {
            let _ = java.child().start_kill();
            let _ = java.wait().await;
        }
        service.close().await.unwrap();
        observation.expect("Java process loss was not observed");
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
