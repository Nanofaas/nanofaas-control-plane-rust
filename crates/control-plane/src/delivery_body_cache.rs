//! Weak sharing of exact-sized encoded HTTP response bodies.

use axum::body::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, Weak};

/// Bound on delivery-body metadata entries. The map holds weak body references;
/// encoded allocations live exactly as long as an HTTP delivery owns them.
pub(crate) const DELIVERY_BODY_CACHE_CAPACITY: usize = 128;

/// Which public envelope a shared delivery body belongs to.
///
/// A terminal execution can be observed through two different schemas: the
/// `:invoke` response and `GET /v1/executions/{id}`. They must never share an
/// encoded body, so the view is an explicit part of the cache key rather than
/// an implicit assumption about the status code.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DeliveryViewKey {
    /// Invocation response; the effective status distinguishes the fresh
    /// callback view (which may keep 0) from the archived view (which maps it
    /// to null).
    Invocation(Option<i32>),
    #[cfg(any(offload_profiles, feature = "ordinary-offload-preview"))]
    NativeAdmissionRefusal,
    /// Archived keyed timeout replay. Java serves a timeout envelope with null
    /// error/output/headers, a different serialized view from any error or
    /// success envelope for the same execution id.
    InvocationTimeout,
    /// `GET /v1/executions/{id}` terminal status envelope. Only terminal
    /// snapshots may use this key; live status is mutable and never cached.
    TerminalExecutionStatus,
}

/// Identity of one serialized delivery envelope.
///
/// Execution ids are unique and never reused. The view is part of the key
/// because the same immutable terminal answer is serialized with different
/// fields and timestamps for invocation and status deliveries.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DeliveryBodyKey {
    pub(crate) execution_id: String,
    pub(crate) view: DeliveryViewKey,
}

/// Exact-sized encoded envelope. `Bytes::from_owner` shares this owner with
/// every frame and clone, so dropping the `Body` at EOF cannot release the
/// allocation while downstream bytes are still live.
pub(crate) struct EncodedBody {
    bytes: Box<[u8]>,
}

impl EncodedBody {
    fn new(bytes: Vec<u8>) -> Self {
        // A boxed slice retains exactly the encoded length; spare `Vec`
        // capacity from `serde_json::to_vec` is discarded.
        Self {
            bytes: bytes.into_boxed_slice(),
        }
    }
}

impl AsRef<[u8]> for EncodedBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// `Bytes::from_owner` requires the owner itself to implement `AsRef<[u8]>`;
/// `Arc<EncodedBody>` only implements `AsRef<EncodedBody>`. This thin wrapper
/// carries the shared owner into each `Bytes` without exposing a second copy.
struct BodyOwner(Arc<EncodedBody>);

impl AsRef<[u8]> for BodyOwner {
    fn as_ref(&self) -> &[u8] {
        // The first `as_ref` unwraps `Arc<EncodedBody>`; the second yields the
        // encoded bytes.
        self.0.as_ref().as_ref()
    }
}

/// Bounded weak map of encoded invocation envelopes. Entries never retain a
/// body; a live entry is upgraded only while a delivery owns the allocation.
#[derive(Default)]
pub(crate) struct DeliveryBodyCache {
    entries: HashMap<DeliveryBodyKey, Weak<EncodedBody>>,
}

impl DeliveryBodyCache {
    fn live(&mut self, key: &DeliveryBodyKey) -> Option<Arc<EncodedBody>> {
        match self.entries.get(key).map(Weak::upgrade) {
            Some(Some(body)) => Some(body),
            Some(None) => {
                self.entries.remove(key);
                None
            }
            None => None,
        }
    }

    fn insert(&mut self, key: DeliveryBodyKey, body: &Arc<EncodedBody>) {
        // Dead owners are cheap to discover and must not consume the bound.
        self.entries.retain(|_, weak| weak.strong_count() > 0);
        if self.entries.len() >= DELIVERY_BODY_CACHE_CAPACITY
            && let Some(victim) = self.entries.keys().next().cloned()
        {
            // Simple bounded eviction, no LRU state: an evicted live body
            // stays owned by its deliveries and is merely reserialized on a
            // later miss.
            self.entries.remove(&victim);
        }
        self.entries.insert(key, Arc::downgrade(body));
    }

    pub(crate) fn get_or_encode<E>(
        &mut self,
        key: DeliveryBodyKey,
        encode: impl FnOnce() -> Result<Vec<u8>, E>,
    ) -> Result<Bytes, E> {
        if let Some(body) = self.live(&key) {
            return Ok(Bytes::from_owner(BodyOwner(body)));
        }
        let encoded = encode()?;
        let body = Arc::new(EncodedBody::new(encoded));
        self.insert(key, &body);
        Ok(Bytes::from_owner(BodyOwner(body)))
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub(crate) fn weak(&self, key: &DeliveryBodyKey) -> Option<Weak<EncodedBody>> {
        self.entries.get(key).cloned()
    }
}
