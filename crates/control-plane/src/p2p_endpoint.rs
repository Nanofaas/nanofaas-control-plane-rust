//! Invocation endpoint announcements. Membership and activation live with the caller.

use std::{net::Ipv4Addr, sync::Arc};

use url::{Host, Url};

use crate::{generation::format_uuid_v4, java_text::java_is_blank};

pub(crate) const TOPIC: &str = "nanofaas.endpoint.v1";
const MAX_BYTES: usize = 4096;
const INCARNATION_BYTES: usize = "00000000-0000-0000-0000-000000000000".len();

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub(crate) node_id: String,
    pub(crate) incarnation: String,
    // Preserve the announced URI spelling. Invocation callers may parse the
    // validated value with the existing HTTP client URL type.
    invocation_uri: String,
}

impl Endpoint {
    pub(crate) fn new(node_id: &str, incarnation: &str, invocation_uri: &str) -> Option<Self> {
        if java_is_blank(node_id)
            || java_is_blank(incarnation)
            || node_id.contains('\n')
            || incarnation.contains('\n')
            || !valid_invocation_uri(invocation_uri)
        {
            return None;
        }
        Some(Self {
            node_id: node_id.into(),
            incarnation: incarnation.into(),
            invocation_uri: invocation_uri.into(),
        })
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn invocation_url(&self) -> Url {
        invocation_url(&self.invocation_uri)
            .expect("endpoint URI was validated during construction")
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        format!(
            "1\n{}\n{}\n{}",
            self.node_id, self.incarnation, self.invocation_uri
        )
        .into_bytes()
    }

    pub(crate) fn decode(payload: &[u8], peer: &str) -> Option<Self> {
        if payload.len() > MAX_BYTES {
            return None;
        }
        let raw = std::str::from_utf8(payload).ok()?;
        let mut fields = raw.split('\n');
        let (Some("1"), Some(node_id), Some(incarnation), Some(uri), None) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return None;
        };
        (node_id == peer)
            .then(|| Self::new(node_id, incarnation, uri))
            .flatten()
    }
}

/// Validated application address. The membership owner stamps a fresh
/// incarnation for every successful join, so the node identity and URI are
/// parsed once at startup and never revalidated on a lifecycle transition.
#[derive(Clone, Debug)]
pub(crate) struct ApplicationEndpoint {
    node_id: String,
    invocation_uri: String,
}

impl ApplicationEndpoint {
    pub(crate) fn new(node_id: &str, invocation_uri: &str) -> Result<Self, &'static str> {
        if java_is_blank(node_id) || node_id.contains('\n') || !valid_invocation_uri(invocation_uri)
        {
            return Err("invalid P2P invocation endpoint");
        }
        // The session adds a fixed-width UUID and the wire adds the version and separators.
        let wire_bytes =
            node_id.len() + invocation_uri.len() + INCARNATION_BYTES + b"1\n\n\n".len();
        if wire_bytes > MAX_BYTES {
            return Err("P2P invocation endpoint announcement exceeds 4096 bytes");
        }
        Ok(Self {
            node_id: node_id.into(),
            invocation_uri: invocation_uri.into(),
        })
    }

    /// Build the immutable announcement for one application session.
    pub(crate) fn snapshot(&self) -> Arc<Endpoint> {
        Arc::new(Endpoint {
            node_id: self.node_id.clone(),
            incarnation: format_uuid_v4(rand::random()),
            invocation_uri: self.invocation_uri.clone(),
        })
    }
}

pub(crate) fn valid_invocation_uri(raw: &str) -> bool {
    invocation_url(raw).is_some()
}

fn invocation_url(raw: &str) -> Option<Url> {
    let Some((scheme, rest)) = raw.split_once("://") else {
        return None;
    };
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    // The URL parser normalizes some input that Java URI rejects. Keep
    // delimiter and escape checks on the original input before parsing.
    if !matches!(scheme, "http" | "https")
        || authority.is_empty()
        || !authority.is_ascii()
        || authority.contains(['@', '%'])
        || path.contains(['[', ']'])
        || raw.bytes().any(|byte| {
            matches!(
                byte,
                0..=32 | b'"' | b'<' | b'>' | b'\\' | b'^' | b'`' | b'{' | b'|' | b'}' | 127
            )
        })
        || raw.as_bytes().iter().enumerate().any(|(index, byte)| {
            *byte == b'%'
                && !raw
                    .as_bytes()
                    .get(index + 1..index + 3)
                    .is_some_and(|escape| escape.iter().all(u8::is_ascii_hexdigit))
        })
    {
        return None;
    }
    let url = if authority.starts_with('[') {
        Url::parse(raw).ok()?
    } else {
        let host = authority.split(':').next()?;
        let labels: Vec<_> = host.strip_suffix('.').unwrap_or(host).split('.').collect();
        if labels.iter().any(|label| {
            !label
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                || !label
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
                || !label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        }) {
            return None;
        }
        let numeric = labels
            .iter()
            .all(|label| label.bytes().all(|byte| byte.is_ascii_digit()));
        if numeric {
            if host.ends_with('.') {
                return None;
            }
            // Java interprets these octets as decimal, while WHATWG URLs
            // interpret a leading zero as octal. Preserve the Java host.
            let ip = match labels.as_slice() {
                [value] => value.parse::<u32>().ok()?.into(),
                [a, b, c, d] => Ipv4Addr::new(
                    a.parse().ok()?,
                    b.parse().ok()?,
                    c.parse().ok()?,
                    d.parse().ok()?,
                ),
                _ => return None,
            };
            Url::parse(&format!("{scheme}://{ip}{}", &rest[host.len()..])).ok()?
        } else {
            if labels.len() > 1 && !labels.last()?.as_bytes()[0].is_ascii_alphabetic() {
                return None;
            }
            let parsed = Url::parse(raw).ok()?;
            if !matches!(parsed.host(), Some(Host::Domain(_))) {
                return None;
            }
            parsed
        }
    };
    (url.host().is_some() && url.query().is_none() && url.fragment().is_none()).then_some(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_wire_is_exact_and_requires_the_selected_peer_identity() {
        let wire = b"1\npeer\nrun-1\nhttps://[::1]:8443/invoke%20here";
        let endpoint = Endpoint::decode(wire, "peer").unwrap();
        assert_eq!(endpoint.encode(), wire);
        assert!(Endpoint::decode(wire, "peer-replaced").is_none());
        assert!(Endpoint::decode(b"2\npeer\nrun\nhttps://example.test", "peer").is_none());
        assert!(Endpoint::decode(b"1\npeer\n\nhttps://example.test", "peer").is_none());
        assert!(Endpoint::decode(b"1\npeer\nrun\nhttps://example.test\n", "peer").is_none());
        assert!(Endpoint::decode(&vec![0; MAX_BYTES + 1], "peer").is_none());
    }

    #[test]
    fn application_endpoint_reuses_the_validated_address_with_a_fresh_incarnation() {
        let template =
            ApplicationEndpoint::new("peer", "https://example.test:8443/invoke").unwrap();
        let first = template.snapshot();
        let second = template.snapshot();
        assert_eq!(first.node_id, "peer");
        assert_eq!(
            first.invocation_url().as_str(),
            "https://example.test:8443/invoke"
        );
        assert_ne!(first.incarnation, second.incarnation);
        assert!(ApplicationEndpoint::new("peer\n", "https://example.test").is_err());
        assert!(ApplicationEndpoint::new("peer", "ftp://example.test").is_err());
    }

    #[test]
    fn application_endpoint_fits_the_peer_wire_limit_in_utf8_bytes() {
        let prefix = "https://example.test/é";
        let sample = ApplicationEndpoint::new("edge", prefix).unwrap();
        let available = MAX_BYTES - sample.snapshot().encode().len();
        let uri = format!("{prefix}{}", "a".repeat(available));
        let wire = ApplicationEndpoint::new("edge", &uri)
            .unwrap()
            .snapshot()
            .encode();
        assert_eq!(wire.len(), MAX_BYTES);
        assert!(Endpoint::decode(&wire, "edge").is_some());

        let oversized = format!("{uri}a");
        assert_eq!(
            ApplicationEndpoint::new("edge", &oversized).unwrap_err(),
            "P2P invocation endpoint announcement exceeds 4096 bytes"
        );
    }

    #[test]
    fn decimal_ipv4_keeps_the_java_destination_and_preserves_wire_spelling() {
        let wire = b"1\npeer\nrun\nhttp://010.001.001.001:8090/invoke";
        let endpoint = Endpoint::decode(wire, "peer").unwrap();
        assert_eq!(endpoint.encode(), wire);
        assert_eq!(
            endpoint.invocation_url().as_str(),
            "http://10.1.1.1:8090/invoke"
        );
    }

    #[test]
    fn rejects_non_explicit_or_non_http_invocation_uris() {
        for raw in [
            "HTTPS://example.test",
            "http:example.test",
            "http:///path",
            "https://@example.test",
            "https://example.test?query",
            "https://example.test#",
            "ftp://example.test",
            " https://example.test",
            "https://host.test/abc\\",
            "https://host.test/bad%6",
            "https://host.test/space here",
            "http://127.1/",
            "http://host_with_underscore/",
            "http://host.99/",
            "http://127.0.0.1:99999/invoke",
            "http://0x10/",
        ] {
            assert!(!valid_invocation_uri(raw), "{raw}");
        }
        assert!(valid_invocation_uri("http://ipv4.example"));
        assert!(valid_invocation_uri("http://[2001:db8::1]:8090/api"));
    }
}
