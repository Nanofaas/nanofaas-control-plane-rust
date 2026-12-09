//! Application messaging on the control plane's active P2P service.

use std::{
    collections::BTreeMap,
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use crate::{
    java_text::java_is_blank,
    p2p_application_requests::{ApplicationClient, PeerSelection},
    p2p_membership_sync::Member,
};

const SUBSCRIPTION_LIMIT: usize = 16;
pub(crate) type SubscriptionFuture = Pin<Box<dyn Future<Output = io::Result<Vec<u8>>> + Send>>;
type Receiver = dyn Fn(String, Vec<u8>) -> SubscriptionFuture + Send + Sync;

/// A client for the membership runtime configured on an `AppState`.
#[derive(Clone)]
pub struct PeerMessaging {
    client: ApplicationClient,
    subscriptions: Weak<Subscriptions>,
}

impl PeerMessaging {
    pub(crate) fn new(client: ApplicationClient, subscriptions: &Arc<Subscriptions>) -> Self {
        Self {
            client,
            subscriptions: Arc::downgrade(subscriptions),
        }
    }

    pub(crate) fn is_live(&self) -> bool {
        self.subscriptions.strong_count() > 0
    }

    /// Send opaque bytes to an active peer without waiting for an application reply.
    pub async fn send(&self, peer: &str, topic: &str, payload: Vec<u8>) -> io::Result<()> {
        validate_topic(topic)?;
        self.client.send(peer, topic, payload).await
    }

    /// Attempt delivery to the active peer snapshot and return its size.
    /// A failed delivery to one peer does not stop or change that count.
    pub async fn broadcast(&self, topic: &str, payload: Vec<u8>) -> io::Result<usize> {
        validate_topic(topic)?;
        self.client.broadcast(topic, payload).await
    }

    /// Wait up to `timeout` for the active peer's application reply.
    pub async fn request(
        &self,
        peer: &str,
        topic: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> io::Result<Vec<u8>> {
        validate_topic(topic)?;
        self.client.request(peer, topic, payload, timeout).await
    }

    /// Register one receiver for a topic. Holding the subscription keeps it registered.
    /// The receiver gets the active sender's peer ID and the opaque payload.
    pub fn subscribe<F>(
        &self,
        topic: &str,
        receiver: impl Fn(String, Vec<u8>) -> F + Send + Sync + 'static,
    ) -> io::Result<PeerSubscription>
    where
        F: Future<Output = io::Result<Vec<u8>>> + Send + 'static,
    {
        self.subscribe_scoped(topic, receiver)
    }

    /// Register a receiver with an explicit lifetime token.
    pub fn subscribe_scoped<F>(
        &self,
        topic: &str,
        receiver: impl Fn(String, Vec<u8>) -> F + Send + Sync + 'static,
    ) -> io::Result<PeerSubscription>
    where
        F: Future<Output = io::Result<Vec<u8>>> + Send + 'static,
    {
        validate_topic(topic)?;
        let subscriptions = self.subscriptions.upgrade().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "P2P application owner closed")
        })?;
        subscriptions.register(
            topic,
            Arc::new(move |peer, bytes| Box::pin(receiver(peer, bytes))),
        )
    }
}

/// Removes exactly its own registration when closed or dropped.
/// A callback accepted by the dispatcher before removal may still finish.
#[must_use = "hold the subscription for as long as it should receive messages"]
pub struct PeerSubscription {
    subscriptions: Weak<Subscriptions>,
    topic: String,
    receiver: Weak<Receiver>,
}

impl PeerSubscription {
    /// Cancel this subscription and release its registered receiver.
    pub fn close(self) {
        drop(self);
    }
}

impl Drop for PeerSubscription {
    fn drop(&mut self) {
        if let Some(subscriptions) = self.subscriptions.upgrade() {
            let removed = {
                let mut receivers = subscriptions
                    .receivers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if receivers
                    .get(&self.topic)
                    .is_some_and(|active| Weak::ptr_eq(&Arc::downgrade(active), &self.receiver))
                {
                    receivers.remove(&self.topic)
                } else {
                    None
                }
            };
            // Dropping a callback can drop other subscription tokens it captured.
            drop(removed);
        }
    }
}

pub(crate) struct Subscriptions {
    receivers: Mutex<BTreeMap<String, Arc<Receiver>>>,
    internal_topics: Vec<&'static str>,
    selected: PeerSelection,
}

impl Subscriptions {
    pub(crate) fn new(internal_topics: Vec<&'static str>, selected: PeerSelection) -> Arc<Self> {
        Arc::new(Self {
            receivers: Mutex::default(),
            internal_topics,
            selected,
        })
    }

    fn register(
        self: &Arc<Self>,
        topic: &str,
        receiver: Arc<Receiver>,
    ) -> io::Result<PeerSubscription> {
        let mut receivers = self.receivers.lock().unwrap_or_else(|e| e.into_inner());
        if self.internal_topics.contains(&topic) || receivers.contains_key(topic) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "P2P topic already registered",
            ));
        }
        if receivers.len() >= SUBSCRIPTION_LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "P2P subscription capacity is occupied",
            ));
        }
        let subscription = PeerSubscription {
            subscriptions: Arc::downgrade(self),
            topic: topic.into(),
            receiver: Arc::downgrade(&receiver),
        };
        receivers.insert(topic.into(), receiver);
        Ok(subscription)
    }

    pub(crate) fn prepare(
        self: &Arc<Self>,
        topic: &str,
        member: &Arc<Member>,
        payload: &[u8],
    ) -> Option<SubscriptionFuture> {
        if !(self.selected)(member) {
            return None;
        }
        let receiver = self
            .receivers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(topic)
            .cloned()?;
        let subscriptions = Arc::clone(self);
        let topic = topic.to_owned();
        let member = Arc::clone(member);
        let payload = payload.to_vec();
        Some(Box::pin(async move {
            let still_registered = subscriptions
                .receivers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&topic)
                .is_some_and(|current| Arc::ptr_eq(current, &receiver));
            if !still_registered || !(subscriptions.selected)(&member) {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "P2P receiver or sender is no longer active",
                ));
            }
            receiver(member.id.clone(), payload).await
        }))
    }
}

fn validate_topic(topic: &str) -> io::Result<()> {
    if java_is_blank(topic) || topic.starts_with("p2p.") || topic.len() > usize::from(u16::MAX) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid or reserved P2P topic",
        ));
    }
    Ok(())
}
