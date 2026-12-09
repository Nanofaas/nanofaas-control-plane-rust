//! Typed ScalaCube membership, metadata, gossip and failure detector control frames.

use std::{collections::BTreeMap, io, sync::Arc};

use crate::p2p_frame::MAX_PAYLOAD_BYTES;
use crate::p2p_java_wire::{
    BASE_WIRE_HANDLE, CLASS_DESCRIPTOR, END_BLOCK_DATA, ENUM, NULL, OBJECT, REFERENCE, Reader,
    STREAM_HEADER, STRING, invalid, write_block, write_modified_utf,
};

#[path = "p2p_failure_detector_wire.rs"]
pub(crate) mod detector;
#[path = "p2p_membership_gossip.rs"]
pub(crate) mod gossip;
#[path = "p2p_metadata_wire.rs"]
pub(crate) mod metadata;

// The original PeerClusterCodec bounds both SyncData and GossipRequest
// entry counts before ScalaCube allocates their lists.
pub(crate) const MAX_RECORDS: usize = 10_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SyncKind {
    Sync,
    Ack,
}

impl SyncKind {
    fn qualifier(self) -> &'static str {
        match self {
            Self::Sync => "sc/membership/sync",
            Self::Ack => "sc/membership/syncAck",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MemberStatus {
    Alive,
    Suspect,
    Leaving,
    Dead,
}

impl MemberStatus {
    fn name(self) -> &'static str {
        match self {
            Self::Alive => "ALIVE",
            Self::Suspect => "SUSPECT",
            Self::Leaving => "LEAVING",
            Self::Dead => "DEAD",
        }
    }

    fn from_name(name: &str) -> io::Result<Self> {
        match name {
            "ALIVE" => Ok(Self::Alive),
            "SUSPECT" => Ok(Self::Suspect),
            "LEAVING" => Ok(Self::Leaving),
            "DEAD" => Ok(Self::Dead),
            _ => Err(invalid("unknown ScalaCube member status")),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Member {
    pub(crate) id: String,
    pub(crate) alias: Option<String>,
    pub(crate) address: String,
    pub(crate) namespace: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MembershipRecord {
    pub(crate) member: Arc<Member>,
    pub(crate) status: MemberStatus,
    pub(crate) incarnation: i32,
}

impl MembershipRecord {
    /// Compare updates within one peer ID before applying lifecycle rules.
    pub(crate) fn overrides(&self, current: Option<&Self>) -> bool {
        use MemberStatus::{Alive, Dead, Leaving, Suspect};

        let Some(current) = current else {
            return matches!(self.status, Alive | Leaving);
        };
        if self.member.id != current.member.id || current.status == Dead {
            return false;
        }
        self.status == Dead
            || self.incarnation > current.incarnation
            || (self.incarnation == current.incarnation
                && self.status == Suspect
                && matches!(current.status, Alive | Leaving))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct MembershipSync {
    pub(crate) kind: SyncKind,
    pub(crate) sender: String,
    pub(crate) correlation: String,
    pub(crate) records: Vec<Arc<MembershipRecord>>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Class {
    Sync,
    Record,
    Member,
    Status,
    Enum,
    MetadataRequest,
    MetadataResponse,
    GossipRequest,
    Gossip,
    GossipMessage,
    PingData,
    AckType,
}

impl Class {
    fn fields(self) -> (&'static str, u64, u8) {
        match self {
            Self::Sync => ("io.scalecube.cluster.membership.SyncData", 1, 0x0c),
            Self::Record => ("io.scalecube.cluster.membership.MembershipRecord", 1, 0x0c),
            Self::Member => ("io.scalecube.cluster.Member", 1, 0x0c),
            Self::Status => ("io.scalecube.cluster.membership.MemberStatus", 0, 0x12),
            Self::Enum => ("java.lang.Enum", 0, 0x12),
            Self::MetadataRequest => ("io.scalecube.cluster.metadata.GetMetadataRequest", 1, 0x0c),
            Self::MetadataResponse => {
                ("io.scalecube.cluster.metadata.GetMetadataResponse", 1, 0x0c)
            }
            Self::GossipRequest => ("io.scalecube.cluster.gossip.GossipRequest", 1, 0x0c),
            Self::Gossip => ("io.scalecube.cluster.gossip.Gossip", 1, 0x0c),
            Self::GossipMessage => ("io.scalecube.cluster.transport.api.Message", 1, 0x0c),
            Self::PingData => ("io.scalecube.cluster.fdetector.PingData", 1, 0x0c),
            Self::AckType => ("io.scalecube.cluster.fdetector.PingData$AckType", 0, 0x12),
        }
    }
}

enum Handle {
    Class(Class),
    String(String),
    Member(Arc<Member>),
    Record(Arc<MembershipRecord>),
    Status(MemberStatus),
    Pending,
}

struct Decoder<'a> {
    reader: Reader<'a>,
    handles: Vec<Handle>,
}

impl<'a> Decoder<'a> {
    fn start(bytes: &'a [u8]) -> io::Result<Self> {
        if bytes.len() > MAX_PAYLOAD_BYTES as usize {
            return Err(invalid("ScalaCube envelope exceeds the frame limit"));
        }
        let mut reader = Reader::new(bytes);
        if reader.read_slice(STREAM_HEADER.len())? != STREAM_HEADER.as_slice() {
            return Err(invalid("invalid ScalaCube stream header"));
        }
        Ok(Self {
            reader,
            handles: Vec::new(),
        })
    }

    fn headers(&mut self, expected: &[&str]) -> io::Result<BTreeMap<String, String>> {
        if self.reader.read_block_u32()? as usize != expected.len() {
            return Err(invalid("unexpected ScalaCube control header count"));
        }
        let mut headers = BTreeMap::new();
        for _ in expected {
            let key = self.reader.read_bounded_block_utf(6)?;
            self.reader.expect_block_consumed()?;
            if !expected.contains(&key.as_str()) || headers.insert(key, self.string()?).is_some() {
                return Err(invalid("unexpected ScalaCube control header"));
            }
        }
        Ok(headers)
    }

    fn reference(&mut self) -> io::Result<&Handle> {
        let index = self
            .reader
            .read_u32()?
            .checked_sub(BASE_WIRE_HANDLE)
            .ok_or_else(|| invalid("invalid membership handle"))?;
        self.handles
            .get(index as usize)
            .ok_or_else(|| invalid("unknown membership handle"))
    }

    fn string(&mut self) -> io::Result<String> {
        match self.reader.read_u8()? {
            STRING => {
                let value = self.reader.read_raw_utf()?;
                self.handles.push(Handle::String(value.clone()));
                Ok(value)
            }
            REFERENCE => match self.reference()? {
                Handle::String(value) => Ok(value.clone()),
                _ => Err(invalid("membership handle is not a string")),
            },
            _ => Err(invalid("expected a membership string")),
        }
    }

    fn class(&mut self, class: Class) -> io::Result<()> {
        match self.reader.read_u8()? {
            REFERENCE => {
                if !matches!(self.reference()?, Handle::Class(actual) if *actual == class) {
                    return Err(invalid("unexpected membership class reference"));
                }
            }
            CLASS_DESCRIPTOR => {
                let (name, uid, flags) = class.fields();
                if self.reader.read_raw_class_name()? != name.as_bytes()
                    || self.reader.read_u64()? != uid
                    || self.reader.read_u8()? != flags
                    || self.reader.read_u16()? != 0
                    || self.reader.read_u8()? != END_BLOCK_DATA
                {
                    return Err(invalid("unexpected membership class descriptor"));
                }
                self.handles.push(Handle::Class(class));
                if matches!(class, Class::Status | Class::AckType) {
                    self.class(Class::Enum)?;
                } else if self.reader.read_u8()? != NULL {
                    return Err(invalid("unexpected membership superclass"));
                }
            }
            _ => return Err(invalid("missing membership class descriptor")),
        }
        Ok(())
    }

    fn object(&mut self, class: Class) -> io::Result<usize> {
        self.class(class)?;
        let index = self.handles.len();
        self.handles.push(Handle::Pending);
        Ok(index)
    }

    fn end(&mut self) -> io::Result<()> {
        self.reader.expect_block_consumed()?;
        if self.reader.read_u8()? != END_BLOCK_DATA {
            return Err(invalid("missing end of membership object"));
        }
        Ok(())
    }

    fn member(&mut self) -> io::Result<Arc<Member>> {
        let token = self.reader.read_u8()?;
        self.member_from(token)
    }

    fn optional_member(&mut self) -> io::Result<Option<Arc<Member>>> {
        let token = self.reader.read_u8()?;
        if token == NULL {
            return Ok(None);
        }
        self.member_from(token).map(Some)
    }

    fn member_from(&mut self, token: u8) -> io::Result<Arc<Member>> {
        match token {
            REFERENCE => match self.reference()? {
                Handle::Member(member) => Ok(member.clone()),
                _ => Err(invalid("membership handle is not a member")),
            },
            OBJECT => {
                let handle = self.object(Class::Member)?;
                let id = self.reader.read_block_utf()?;
                let alias = self
                    .reader
                    .read_block_bool()?
                    .then(|| self.reader.read_block_utf())
                    .transpose()?;
                let address = self.reader.read_block_utf()?;
                let namespace = self.reader.read_block_utf()?;
                self.end()?;
                let member = Arc::new(Member {
                    id,
                    alias,
                    address,
                    namespace,
                });
                self.handles[handle] = Handle::Member(Arc::clone(&member));
                Ok(member)
            }
            _ => Err(invalid("expected ScalaCube member")),
        }
    }

    fn status(&mut self) -> io::Result<MemberStatus> {
        match self.reader.read_u8()? {
            REFERENCE => match self.reference()? {
                Handle::Status(status) => Ok(*status),
                _ => Err(invalid("membership handle is not a status")),
            },
            ENUM => {
                let handle = self.object(Class::Status)?;
                let status = MemberStatus::from_name(&self.string()?)?;
                self.handles[handle] = Handle::Status(status);
                Ok(status)
            }
            _ => Err(invalid("expected ScalaCube member status")),
        }
    }

    fn record(&mut self) -> io::Result<Arc<MembershipRecord>> {
        match self.reader.read_u8()? {
            REFERENCE => match self.reference()? {
                Handle::Record(record) => Ok(record.clone()),
                _ => Err(invalid("membership handle is not a record")),
            },
            OBJECT => {
                let handle = self.object(Class::Record)?;
                let member = self.member()?;
                let status = self.status()?;
                let incarnation = self.reader.read_block_i32()?;
                self.end()?;
                let record = Arc::new(MembershipRecord {
                    member,
                    status,
                    incarnation,
                });
                self.handles[handle] = Handle::Record(Arc::clone(&record));
                Ok(record)
            }
            _ => Err(invalid("expected ScalaCube membership record")),
        }
    }
}

struct ControlHeaders {
    qualifier: String,
    sender: String,
    correlation: String,
}

fn decode_control(bytes: &[u8]) -> io::Result<(Decoder<'_>, ControlHeaders)> {
    let mut decoder = Decoder::start(bytes)?;
    let mut headers = decoder.headers(&["q", "sender", "cid"])?;
    let qualifier = headers
        .remove("q")
        .ok_or_else(|| invalid("missing control qualifier"))?;
    let sender = headers
        .remove("sender")
        .ok_or_else(|| invalid("missing control sender"))?;
    let correlation = headers
        .remove("cid")
        .ok_or_else(|| invalid("missing control correlation"))?;
    if sender.is_empty() || correlation.is_empty() {
        return Err(invalid("empty control sender or correlation"));
    }
    Ok((
        decoder,
        ControlHeaders {
            qualifier,
            sender,
            correlation,
        },
    ))
}

pub(crate) fn decode(bytes: &[u8]) -> io::Result<MembershipSync> {
    let (mut decoder, headers) = decode_control(bytes)?;
    let kind = match headers.qualifier.as_str() {
        "sc/membership/sync" => SyncKind::Sync,
        "sc/membership/syncAck" => SyncKind::Ack,
        _ => return Err(invalid("unsupported membership qualifier")),
    };
    if decoder.reader.read_u8()? != OBJECT {
        return Err(invalid("expected ScalaCube SyncData"));
    }
    decoder.object(Class::Sync)?;
    let count = decoder.reader.read_block_u32()? as usize;
    decoder.reader.expect_block_consumed()?;
    if count > MAX_RECORDS || count > decoder.reader.remaining() {
        return Err(invalid("membership record count exceeds its limit"));
    }
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        records.push(decoder.record()?);
    }
    decoder.end()?;
    if !decoder.reader.is_empty() {
        return Err(invalid("trailing bytes in membership envelope"));
    }
    Ok(MembershipSync {
        kind,
        sender: headers.sender,
        correlation: headers.correlation,
        records,
    })
}

struct Encoder {
    bytes: Vec<u8>,
    next_handle: u32,
    classes: [Option<u32>; Class::AckType as usize + 1],
    statuses: [Option<u32>; 4],
    records: BTreeMap<*const MembershipRecord, u32>,
    members: BTreeMap<*const Member, u32>,
}

impl Encoder {
    fn new() -> Self {
        Self {
            bytes: STREAM_HEADER.to_vec(),
            next_handle: BASE_WIRE_HANDLE,
            classes: [None; Class::AckType as usize + 1],
            statuses: [None; 4],
            records: BTreeMap::new(),
            members: BTreeMap::new(),
        }
    }

    fn headers(&mut self, headers: &[(&str, &str)]) -> io::Result<()> {
        let mut block = (headers.len() as u32).to_be_bytes().to_vec();
        for &(name, value) in headers {
            write_modified_utf(&mut block, name)?;
            write_block(&mut self.bytes, &block)?;
            block.clear();
            self.string(value)?;
        }
        Ok(())
    }

    fn handle(&mut self) -> u32 {
        let handle = self.next_handle;
        self.next_handle += 1;
        handle
    }

    fn reference(&mut self, handle: u32) {
        self.bytes.push(REFERENCE);
        self.bytes.extend_from_slice(&handle.to_be_bytes());
    }

    fn class(&mut self, class: Class) -> io::Result<()> {
        if let Some(handle) = self.classes[class as usize] {
            self.reference(handle);
            return Ok(());
        }
        self.classes[class as usize] = Some(self.handle());
        let (name, uid, flags) = class.fields();
        self.bytes.push(CLASS_DESCRIPTOR);
        write_modified_utf(&mut self.bytes, name)?;
        self.bytes.extend_from_slice(&uid.to_be_bytes());
        self.bytes.extend_from_slice(&[flags, 0, 0, END_BLOCK_DATA]);
        if matches!(class, Class::Status | Class::AckType) {
            self.class(Class::Enum)?;
        } else {
            self.bytes.push(NULL);
        }
        Ok(())
    }

    fn object(&mut self, token: u8, class: Class) -> io::Result<u32> {
        self.bytes.push(token);
        self.class(class)?;
        Ok(self.handle())
    }

    fn string(&mut self, value: &str) -> io::Result<()> {
        self.bytes.push(STRING);
        self.handle();
        write_modified_utf(&mut self.bytes, value)
    }

    fn member(&mut self, member: &Arc<Member>) -> io::Result<()> {
        let identity = Arc::as_ptr(member);
        if let Some(handle) = self.members.get(&identity).copied() {
            self.reference(handle);
            return Ok(());
        }
        let handle = self.object(OBJECT, Class::Member)?;
        self.members.insert(identity, handle);
        let mut fields = Vec::new();
        write_modified_utf(&mut fields, &member.id)?;
        fields.push(u8::from(member.alias.is_some()));
        if let Some(alias) = &member.alias {
            write_modified_utf(&mut fields, alias)?;
        }
        write_modified_utf(&mut fields, &member.address)?;
        write_modified_utf(&mut fields, &member.namespace)?;
        write_block(&mut self.bytes, &fields)?;
        self.bytes.push(END_BLOCK_DATA);
        Ok(())
    }

    fn record(&mut self, record: &Arc<MembershipRecord>) -> io::Result<()> {
        let identity = Arc::as_ptr(record);
        if let Some(handle) = self.records.get(&identity).copied() {
            self.reference(handle);
            return Ok(());
        }
        let handle = self.object(OBJECT, Class::Record)?;
        self.records.insert(identity, handle);
        self.member(&record.member)?;

        let status = record.status as usize;
        if let Some(handle) = self.statuses[status] {
            self.reference(handle);
        } else {
            self.statuses[status] = Some(self.object(ENUM, Class::Status)?);
            self.string(record.status.name())?;
        }
        write_block(&mut self.bytes, &record.incarnation.to_be_bytes())?;
        self.bytes.push(END_BLOCK_DATA);
        Ok(())
    }
}

fn encode_control(qualifier: &str, sender: &str, correlation: &str) -> io::Result<Encoder> {
    if sender.is_empty() || correlation.is_empty() {
        return Err(invalid("empty control sender or correlation"));
    }
    let mut encoder = Encoder::new();
    encoder.headers(&[("q", qualifier), ("sender", sender), ("cid", correlation)])?;
    Ok(encoder)
}

pub(crate) fn encode(message: &MembershipSync) -> io::Result<Vec<u8>> {
    if message.records.len() > MAX_RECORDS {
        return Err(invalid("membership record count exceeds its limit"));
    }
    let mut encoder = encode_control(
        message.kind.qualifier(),
        &message.sender,
        &message.correlation,
    )?;
    encoder.object(OBJECT, Class::Sync)?;
    write_block(
        &mut encoder.bytes,
        &(message.records.len() as u32).to_be_bytes(),
    )?;
    for record in &message.records {
        encoder.record(record)?;
        if encoder.bytes.len() >= MAX_PAYLOAD_BYTES as usize {
            return Err(invalid("membership envelope exceeds the frame limit"));
        }
    }
    encoder.bytes.push(END_BLOCK_DATA);
    Ok(encoder.bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn membership_record_order_matches_pinned_scalecube() {
        let table = include_str!("../../../tools/java-oracles/p2p-membership/record-order.tsv");
        let fixture: Vec<_> = table
            .lines()
            .map(|line| {
                let (status, rest) = line.split_once('\t').unwrap();
                let (incarnation, expected) = rest.split_once('\t').unwrap();
                (
                    MemberStatus::from_name(status).unwrap(),
                    incarnation.parse().unwrap(),
                    expected,
                )
            })
            .collect();

        let incoming = Arc::new(Member {
            id: "edge-one".into(),
            alias: Some("new".into()),
            address: "127.0.0.1:7733".into(),
            namespace: "default".into(),
        });
        let previous = Arc::new(Member {
            id: "edge-one".into(),
            alias: Some("old".into()),
            address: "127.0.0.1:7744".into(),
            namespace: "default".into(),
        });
        let current_records: Vec<_> = fixture
            .iter()
            .map(|&(status, incarnation, _)| MembershipRecord {
                member: Arc::clone(&previous),
                status,
                incarnation,
            })
            .collect();

        assert_eq!(fixture.len(), 20);
        for (status, incarnation, expected) in fixture {
            let update = MembershipRecord {
                member: Arc::clone(&incoming),
                status,
                incarnation,
            };
            let actual: String = std::iter::once(None)
                .chain(current_records.iter().map(Some))
                .map(|current| if update.overrides(current) { '1' } else { '0' })
                .collect();
            assert_eq!(actual, expected, "{status:?} {incarnation}");
        }
    }

    fn captured(kind: &str) -> Vec<u8> {
        let table =
            include_str!("../../../tools/java-oracles/p2p-membership/observed-control-wire.tsv");
        let line = table
            .lines()
            .find(|line| line.split('\t').next() == Some(kind))
            .unwrap();
        let (_, wire) = line.rsplit_once('\t').unwrap();
        (0..wire.len())
            .step_by(2)
            .map(|offset| u8::from_str_radix(&wire[offset..offset + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn captured_java_sync_and_ack_round_trip_exactly() {
        for (kind, sender, members) in [
            (SyncKind::Sync, "127.0.0.1:38047", &["joining"][..]),
            (SyncKind::Ack, "127.0.0.1:39031", &["joining", "anchor"][..]),
        ] {
            let frame = captured(kind.qualifier());
            let decoded = decode(&frame).unwrap();
            assert_eq!(decoded.kind, kind);
            assert_eq!(decoded.sender, sender);
            assert_eq!(decoded.correlation, "0cfff14b-d7dc-47cf-9c51-42ca539672bd");
            assert_eq!(decoded.records.len(), members.len());
            for (record, expected) in decoded.records.iter().zip(members) {
                assert_eq!(record.member.id, *expected);
                assert_eq!(record.member.alias.as_deref(), Some(*expected));
                assert_eq!(record.member.namespace, "default");
                assert_eq!(record.status, MemberStatus::Alive);
                assert_eq!(record.incarnation, 0);
            }
            assert_eq!(encode(&decoded).unwrap(), frame);
        }
    }

    #[test]
    fn membership_collection_bounds_are_checked_in_sync_ack_and_gossip() {
        let over_limit = u32::try_from(MAX_RECORDS + 1).unwrap();
        for count in [0, over_limit, i32::MAX as u32, u32::MAX] {
            for kind in [SyncKind::Sync, SyncKind::Ack] {
                let mut frame =
                    encode_control(kind.qualifier(), "127.0.0.1:7733", "bounds").unwrap();
                frame.object(OBJECT, Class::Sync).unwrap();
                write_block(&mut frame.bytes, &count.to_be_bytes()).unwrap();
                if count == 0 {
                    frame.bytes.push(END_BLOCK_DATA);
                    let message = decode(&frame.bytes).unwrap();
                    assert_eq!(message.kind, kind);
                    assert!(message.records.is_empty());
                } else {
                    // For MAX_RECORDS + 1, the bytes-remaining guard alone
                    // would pass. Assert the error from the count check.
                    frame.bytes.resize(frame.bytes.len() + MAX_RECORDS + 1, 0);
                    let error = decode(&frame.bytes).unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                    assert_eq!(
                        error.to_string(),
                        "membership record count exceeds its limit"
                    );
                }
            }

            let mut frame = Encoder::new();
            frame
                .headers(&[("q", "sc/gossip/req"), ("sender", "127.0.0.1:7733")])
                .unwrap();
            frame.object(OBJECT, Class::GossipRequest).unwrap();
            write_block(&mut frame.bytes, &count.to_be_bytes()).unwrap();
            if count == 0 {
                let mut from = Vec::new();
                write_modified_utf(&mut from, "sender").unwrap();
                write_block(&mut frame.bytes, &from).unwrap();
                frame.bytes.push(END_BLOCK_DATA);
                assert!(gossip::decode(&frame.bytes).unwrap().entries.is_empty());
            } else {
                frame.bytes.resize(frame.bytes.len() + MAX_RECORDS + 1, 0);
                let error = gossip::decode(&frame.bytes).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                assert_eq!(error.to_string(), "gossip entry count exceeds its limit");
            }
        }
    }

    #[test]
    fn membership_collections_accept_the_exact_shared_limit() {
        for kind in [SyncKind::Sync, SyncKind::Ack] {
            let mut message = decode(&captured(kind.qualifier())).unwrap();
            let record = Arc::clone(&message.records[0]);
            message.records.resize(MAX_RECORDS, record);
            let decoded = decode(&encode(&message).unwrap()).unwrap();
            assert_eq!(decoded, message);
        }

        let mut message = gossip::decode(&captured("sc/gossip/req")).unwrap();
        let entry = message.entries[0].clone();
        message.entries.resize(MAX_RECORDS, entry);
        let decoded = gossip::decode(&gossip::encode(&message).unwrap()).unwrap();
        assert_eq!(decoded, message);
    }

    #[test]
    fn maximum_incarnation_is_preserved_in_membership_messages() {
        for kind in [SyncKind::Sync, SyncKind::Ack] {
            let frame = captured(kind.qualifier());
            let mut message = decode(&frame).unwrap();
            Arc::make_mut(&mut message.records[0]).incarnation = i32::MAX;
            let decoded = decode(&encode(&message).unwrap()).unwrap();
            assert_eq!(decoded, message);
            assert_eq!(decoded.records[0].incarnation, i32::MAX);
        }

        let mut message = gossip::decode(&captured("sc/gossip/req")).unwrap();
        Arc::make_mut(&mut message.entries[0].record).incarnation = i32::MAX;
        let decoded = gossip::decode(&gossip::encode(&message).unwrap()).unwrap();
        assert_eq!(decoded, message);
        assert_eq!(decoded.entries[0].record.incarnation, i32::MAX);
    }

    #[test]
    fn references_preserve_shared_objects_and_java_utf() {
        let member = Arc::new(Member {
            id: "edge-one".to_owned(),
            alias: Some("mélèze\0🙂".to_owned()),
            address: "127.0.0.1:7733".to_owned(),
            namespace: "default".to_owned(),
        });
        let first = Arc::new(MembershipRecord {
            member: Arc::clone(&member),
            status: MemberStatus::Suspect,
            incarnation: 45,
        });
        let message = MembershipSync {
            kind: SyncKind::Ack,
            sender: "127.0.0.1:7733".to_owned(),
            correlation: "roundtrip".to_owned(),
            records: vec![
                Arc::clone(&first),
                Arc::new(MembershipRecord {
                    member,
                    status: MemberStatus::Leaving,
                    incarnation: 46,
                }),
                first,
            ],
        };
        let decoded = decode(&encode(&message).unwrap()).unwrap();
        assert_eq!(decoded, message);
        assert!(Arc::ptr_eq(&decoded.records[0], &decoded.records[2]));
        assert!(Arc::ptr_eq(
            &decoded.records[0].member,
            &decoded.records[1].member
        ));
    }

    #[test]
    fn decoding_rejects_truncation_and_an_invalid_membership_class() {
        let mut frame = captured(SyncKind::Ack.qualifier());
        for length in 0..frame.len() {
            assert!(
                decode(&frame[..length]).is_err(),
                "accepted prefix {length}"
            );
        }
        let marker = b"io.scalecube.cluster.membership.MembershipRecord";
        let offset = frame
            .windows(marker.len())
            .position(|slice| slice == marker)
            .unwrap();
        frame[offset] = b'x';
        assert!(decode(&frame).is_err());
    }
}
