//! Peer identity and receiver contract used by application messaging.

use nanofaas_scalecube_wire::membership::Member;
use std::sync::Arc;
#[cfg(any(offload_one_shot, all(test, unix)))]
use std::{future::Future, time::Duration};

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

pub(crate) type PeerSelection = Arc<dyn Fn(&Arc<Member>) -> bool + Send + Sync>;

/// Application traffic and detached views of the current membership.
/// The application never owns the listener or changes the live peer table.
#[cfg(offload_one_shot)]
pub(crate) trait ApplicationPeers {
    type Requests: ApplicationRequests;

    fn endpoint_reader(&self) -> impl Fn() -> Vec<Arc<Endpoint>> + Clone + Send + Sync + 'static;

    fn active_endpoint_reader(
        &self,
    ) -> impl Fn() -> Option<Arc<Endpoint>> + Clone + Send + Sync + 'static;

    fn application_client(&self) -> Self::Requests;
}

/// Bounded request traffic selected by the membership owner.
#[cfg(offload_one_shot)]
pub(crate) trait ApplicationRequests: Clone + Send + Sync + 'static {
    fn request(
        &self,
        peer: &str,
        topic: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> impl Future<Output = std::io::Result<Vec<u8>>> + Send;
}

type ApplicationResponse = Arc<dyn Fn(&Arc<Member>) -> Option<Vec<u8>> + Send + Sync>;

#[cfg(any(offload_one_shot, all(test, unix)))]
pub(crate) type ReplyFuture = std::pin::Pin<Box<dyn Future<Output = Vec<u8>> + Send>>;
#[cfg(any(offload_one_shot, all(test, unix)))]
type PrepareReply = Box<dyn Fn(&Arc<Member>, &[u8]) -> Option<ReplyFuture> + Send + Sync>;

enum ApplicationHandler {
    Immediate {
        payload_size: Option<usize>,
        response: ApplicationResponse,
    },
    #[cfg(any(offload_one_shot, all(test, unix)))]
    Deferred {
        prepare: PrepareReply,
        timeout: Duration,
    },
}

pub(crate) enum ApplicationReply {
    Immediate {
        member: Arc<Member>,
        response: ApplicationResponse,
    },
    #[cfg(any(offload_one_shot, all(test, unix)))]
    Deferred {
        reply: ReplyFuture,
        timeout: Duration,
    },
    #[cfg(feature = "p2p-discovery")]
    Subscribed(SubscriptionFuture),
}

pub(crate) struct ApplicationRoute {
    pub(crate) topic: &'static str,
    handler: ApplicationHandler,
}

impl ApplicationRoute {
    #[cfg(feature = "p2p-discovery")]
    pub(crate) fn topic(&self) -> &'static str {
        self.topic
    }

    pub(crate) fn new(
        topic: &'static str,
        payload_size: Option<usize>,
        response: impl Fn(&Arc<Member>) -> Option<Vec<u8>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            topic,
            handler: ApplicationHandler::Immediate {
                payload_size,
                response: Arc::new(response),
            },
        }
    }

    #[cfg(any(offload_one_shot, all(test, unix)))]
    pub(crate) fn deferred(
        topic: &'static str,
        timeout: Duration,
        prepare: impl Fn(&Arc<Member>, &[u8]) -> Option<ReplyFuture> + Send + Sync + 'static,
    ) -> Self {
        Self {
            topic,
            handler: ApplicationHandler::Deferred {
                prepare: Box::new(prepare),
                timeout,
            },
        }
    }

    pub(crate) fn prepare(&self, member: &Arc<Member>, payload: &[u8]) -> Option<ApplicationReply> {
        match &self.handler {
            ApplicationHandler::Immediate {
                payload_size,
                response,
            } => {
                if payload_size.is_some_and(|size| size != payload.len()) {
                    return None;
                }
                Some(ApplicationReply::Immediate {
                    member: Arc::clone(member),
                    response: Arc::clone(response),
                })
            }
            #[cfg(any(offload_one_shot, all(test, unix)))]
            ApplicationHandler::Deferred { prepare, timeout } => Some(ApplicationReply::Deferred {
                reply: prepare(member, payload)?,
                timeout: *timeout,
            }),
        }
    }
}
