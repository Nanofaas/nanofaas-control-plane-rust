//! Length framing used by the pinned ScalaCube TCP transport.
//! The connection owner supplies its deadline and closes on a framing error.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const PREFIX_BYTES: u32 = 4;
pub const MAX_PAYLOAD_BYTES: u32 = 2 * 1024 * 1024 - PREFIX_BYTES;

pub async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Option<Vec<u8>>> {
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

pub async fn write_frame(writer: &mut (impl AsyncWrite + Unpin), payload: &[u8]) -> io::Result<()> {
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
        include_str!("../fixtures/wire.tsv").lines().map(|line| {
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
