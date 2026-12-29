//! Shared admission triggers used even when no forwarding strategy is installed.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffloadTrigger {
    Eager,
    Depth,
    EstWait,
}

impl OffloadTrigger {
    pub const ALL: [Self; 3] = [Self::Eager, Self::Depth, Self::EstWait];

    pub fn label(self) -> &'static str {
        match self {
            Self::Eager => "eager",
            Self::Depth => "depth",
            Self::EstWait => "est_wait",
        }
    }
}

/// Incoming forwarding metadata is an invocation contract even in core-only builds.
#[derive(Clone, Copy)]
pub enum InboundHop<'a> {
    Original,
    Legacy,
    Native {
        node: &'a str,
        incarnation: &'a str,
        epoch: i64,
        assignment: &'a str,
    },
}

impl<'a> InboundHop<'a> {
    /// Accept normalized names and raw values without depending on the HTTP framework.
    pub fn parse<K, V>(headers: impl IntoIterator<Item = (&'a K, &'a V)>) -> Result<Self, ()>
    where
        K: AsRef<str> + 'a,
        V: AsRef<[u8]> + 'a,
    {
        let mut hop = None;
        let mut duplicate_hop = false;
        let (mut version, mut origin, mut epoch, mut assignment) = (None, None, None, None);
        for (name, value) in headers {
            let Some(field) = name.as_ref().strip_prefix("x-nanofaas-offload-") else {
                continue;
            };
            let slot = match field {
                "hop" => {
                    duplicate_hop |= hop.replace(value.as_ref()).is_some();
                    continue;
                }
                "version" => &mut version,
                "origin" => &mut origin,
                "epoch" => &mut epoch,
                "assignment" => &mut assignment,
                _ => return Err(()),
            };
            if slot
                .replace(std::str::from_utf8(value.as_ref()).map_err(|_| ())?)
                .is_some()
            {
                return Err(());
            }
        }
        // A hop marker alone identifies ordinary forwarding, regardless of its value.
        if version.is_none() && origin.is_none() && epoch.is_none() && assignment.is_none() {
            return Ok(if hop.is_some() {
                Self::Legacy
            } else {
                Self::Original
            });
        }
        if duplicate_hop || hop != Some(b"1".as_slice()) || version != Some("1") {
            return Err(());
        }
        let sender = origin.ok_or(())?;
        let epoch_header = epoch.ok_or(())?;
        let assignment = assignment.ok_or(())?;
        let (node, incarnation) = sender.rsplit_once('@').ok_or(())?;
        if node.is_empty()
            || incarnation.is_empty()
            || sender.encode_utf16().count() > 513
            || epoch_header.len() > 19
            || !epoch_header.bytes().all(|byte| byte.is_ascii_digit())
            || crate::java_text::java_is_blank(assignment)
            || assignment.encode_utf16().count() > 256
        {
            return Err(());
        }
        let epoch = epoch_header.parse().map_err(|_| ())?;
        Ok(Self::Native {
            node,
            incarnation,
            epoch,
            assignment,
        })
    }
}
