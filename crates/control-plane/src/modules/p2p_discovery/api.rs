//! Peer identity and receiver contract used by application messaging.

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub(crate) node_id: String,
    pub(crate) incarnation: String,
    // Preserve the announced URI spelling. Invocation callers may parse the
    // validated value with the existing HTTP client URL type.
    pub(crate) invocation_uri: String,
}

#[cfg(feature = "p2p-discovery")]
pub(crate) type SubscriptionFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<Vec<u8>>> + Send>>;
