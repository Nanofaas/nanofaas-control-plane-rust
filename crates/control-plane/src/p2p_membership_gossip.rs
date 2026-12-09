//! ScalaCube gossip of membership records, as sent by NanoFaaS peers.

use super::{Class, Decoder, Encoder, MAX_RECORDS, MembershipRecord};
use crate::p2p_frame::MAX_PAYLOAD_BYTES;
use crate::p2p_java_wire::{END_BLOCK_DATA, OBJECT, invalid, write_block, write_modified_utf};

const REQUEST: &str = "sc/gossip/req";
const MEMBERSHIP: &str = "sc/membership/gossip";
use std::{io, sync::Arc};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Gossip {
    pub(crate) gossiper_id: String,
    pub(crate) sequence: i64,
    pub(crate) record: Arc<MembershipRecord>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct MembershipGossip {
    pub(crate) sender: String,
    pub(crate) from: String,
    pub(crate) entries: Vec<Gossip>,
}

pub(crate) fn decode(bytes: &[u8]) -> io::Result<MembershipGossip> {
    let mut decoder = Decoder::start(bytes)?;
    let mut headers = decoder.headers(&["q", "sender"])?;
    if headers.get("q").map(String::as_str) != Some(REQUEST) || decoder.reader.read_u8()? != OBJECT
    {
        return Err(invalid("expected ScalaCube gossip request"));
    }
    let sender = headers
        .remove("sender")
        .filter(|sender| !sender.is_empty())
        .ok_or_else(|| invalid("missing gossip sender"))?;
    decoder.object(Class::GossipRequest)?;
    let count = decoder.reader.read_block_u32()? as usize;
    decoder.reader.expect_block_consumed()?;
    if count > MAX_RECORDS || count > decoder.reader.remaining() {
        return Err(invalid("gossip entry count exceeds its limit"));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        if decoder.reader.read_u8()? != OBJECT {
            return Err(invalid("expected ScalaCube gossip entry"));
        }
        decoder.object(Class::Gossip)?;
        let gossiper_id = decoder.reader.read_block_utf()?;
        decoder.reader.expect_block_consumed()?;
        if gossiper_id.is_empty() || decoder.reader.read_u8()? != OBJECT {
            return Err(invalid("invalid ScalaCube gossip entry"));
        }
        decoder.object(Class::GossipMessage)?;
        let message = decoder.headers(&["q"])?;
        if message.get("q").map(String::as_str) != Some(MEMBERSHIP) {
            return Err(invalid("unsupported ScalaCube gossip topic"));
        }
        let record = decoder.record()?;
        decoder.end()?;
        let sequence = decoder.reader.read_block_i64()?;
        decoder.end()?;
        entries.push(Gossip {
            gossiper_id,
            sequence,
            record,
        });
    }
    let from = decoder.reader.read_block_utf()?;
    decoder.end()?;
    if from.is_empty() || !decoder.reader.is_empty() {
        return Err(invalid("invalid ScalaCube gossip trailer"));
    }
    Ok(MembershipGossip {
        sender,
        from,
        entries,
    })
}

pub(crate) fn encode(message: &MembershipGossip) -> io::Result<Vec<u8>> {
    if message.sender.is_empty() || message.from.is_empty() || message.entries.len() > MAX_RECORDS {
        return Err(invalid("invalid ScalaCube gossip headers or entry count"));
    }
    let mut encoder = Encoder::new();
    encoder.headers(&[("q", REQUEST), ("sender", &message.sender)])?;
    encoder.object(OBJECT, Class::GossipRequest)?;
    write_block(
        &mut encoder.bytes,
        &(message.entries.len() as u32).to_be_bytes(),
    )?;
    for entry in &message.entries {
        if entry.gossiper_id.is_empty() {
            return Err(invalid("missing ScalaCube gossiper ID"));
        }
        encoder.object(OBJECT, Class::Gossip)?;
        write_utf_block(&mut encoder.bytes, &entry.gossiper_id)?;
        encoder.object(OBJECT, Class::GossipMessage)?;
        encoder.headers(&[("q", MEMBERSHIP)])?;
        encoder.record(&entry.record)?;
        encoder.bytes.push(END_BLOCK_DATA);
        write_block(&mut encoder.bytes, &entry.sequence.to_be_bytes())?;
        encoder.bytes.push(END_BLOCK_DATA);
        if encoder.bytes.len() >= MAX_PAYLOAD_BYTES as usize {
            return Err(invalid("ScalaCube gossip envelope exceeds the frame limit"));
        }
    }
    write_utf_block(&mut encoder.bytes, &message.from)?;
    encoder.bytes.push(END_BLOCK_DATA);
    if encoder.bytes.len() > MAX_PAYLOAD_BYTES as usize {
        return Err(invalid("ScalaCube gossip envelope exceeds the frame limit"));
    }
    Ok(encoder.bytes)
}

fn write_utf_block(output: &mut Vec<u8>, value: &str) -> io::Result<()> {
    let mut field = Vec::new();
    write_modified_utf(&mut field, value)?;
    write_block(output, &field)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p_membership_sync::MemberStatus;

    fn capture() -> Vec<u8> {
        let table =
            include_str!("../../../tools/java-oracles/p2p-membership/observed-control-wire.tsv");
        let (_, wire) = table
            .lines()
            .find(|row| row.starts_with("sc/gossip/req\t"))
            .unwrap()
            .rsplit_once('\t')
            .unwrap();
        from_hex(wire)
    }

    fn from_hex(wire: &str) -> Vec<u8> {
        (0..wire.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&wire[index..index + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn captured_java_membership_gossip_round_trips_exactly() {
        let wire = capture();
        let message = decode(&wire).unwrap();
        assert_eq!(message.sender, "127.0.0.1:39031");
        assert_eq!(message.from, "anchor");
        let [entry] = message.entries.as_slice() else {
            panic!("expected one gossip");
        };
        assert_eq!(entry.gossiper_id, "anchor");
        assert_eq!(entry.sequence, 0);
        assert_eq!(entry.record.member.id, "joining");
        assert_eq!(entry.record.member.address, "127.0.0.1:38047");
        assert_eq!(entry.record.status, MemberStatus::Alive);
        assert_eq!(entry.record.incarnation, 0);
        assert_eq!(encode(&message).unwrap(), wire);
    }

    #[test]
    fn java_gossip_batch_preserves_membership_and_forwarding_identity() {
        let wire = include_str!("../../../tools/java-oracles/p2p-membership/gossip-multiple.hex");
        let java = decode(&from_hex(wire.trim())).unwrap();
        let reencoded = decode(&encode(&java).unwrap()).unwrap();
        assert_eq!(java, reencoded);
        for batch in [&java, &reencoded] {
            assert_eq!(batch.sender, "127.0.0.1:7733");
            assert_eq!(batch.from, "forwarder");
            let [first, second, third] = batch.entries.as_slice() else {
                panic!("expected three gossips");
            };
            assert_eq!(first.gossiper_id, "anchor");
            assert_eq!(second.gossiper_id, "peer");
            assert_eq!(third.gossiper_id, "mélèze");
            assert_eq!(
                [first.sequence, second.sequence, third.sequence],
                [0, 7, 4_294_967_296]
            );
            assert_eq!(first.record.status, MemberStatus::Suspect);
            assert_eq!(first.record.incarnation, 41);
            assert_eq!(third.record.status, MemberStatus::Leaving);
            assert_eq!(third.record.incarnation, 42);
            assert_eq!(first.record.member.alias.as_deref(), Some("mélèze"));
            assert!(Arc::ptr_eq(&first.record, &second.record));
            assert!(Arc::ptr_eq(&first.record.member, &third.record.member));
        }
    }

    #[test]
    fn rejects_extra_headers_inside_a_membership_gossip_entry() {
        let message = decode(&capture()).unwrap();
        let [entry] = message.entries.as_slice() else {
            panic!("expected one gossip");
        };
        let mut headers = vec![("q", MEMBERSHIP)];
        for extra in [false, true] {
            if extra {
                headers.push(("sender", &message.sender));
            }
            let mut frame = Encoder::new();
            frame
                .headers(&[("q", REQUEST), ("sender", &message.sender)])
                .unwrap();
            frame.object(OBJECT, Class::GossipRequest).unwrap();
            write_block(&mut frame.bytes, &1u32.to_be_bytes()).unwrap();
            frame.object(OBJECT, Class::Gossip).unwrap();
            write_utf_block(&mut frame.bytes, &entry.gossiper_id).unwrap();
            frame.object(OBJECT, Class::GossipMessage).unwrap();
            frame.headers(&headers).unwrap();
            frame.record(&entry.record).unwrap();
            frame.bytes.push(END_BLOCK_DATA);
            write_block(&mut frame.bytes, &entry.sequence.to_be_bytes()).unwrap();
            frame.bytes.push(END_BLOCK_DATA);
            write_utf_block(&mut frame.bytes, &message.from).unwrap();
            frame.bytes.push(END_BLOCK_DATA);
            if extra {
                let error = decode(&frame.bytes).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                assert_eq!(
                    error.to_string(),
                    "unexpected ScalaCube control header count"
                );
            } else {
                assert_eq!(frame.bytes, capture());
                assert_eq!(decode(&frame.bytes).unwrap(), message);
            }
        }
    }

    #[test]
    fn gossip_requires_a_complete_envelope() {
        let mut wire = capture();
        for end in 0..wire.len() {
            assert!(decode(&wire[..end]).is_err());
        }
        wire.push(0);
        assert!(decode(&wire).is_err());
    }
}
