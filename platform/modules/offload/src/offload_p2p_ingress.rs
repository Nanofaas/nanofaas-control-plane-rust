//! Connect a selected peer's application request to the one-shot owner.

use std::{
    future::{Future, ready},
    pin::Pin,
    sync::Arc,
};

use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    offload_auction_codec::MAX_BYTES,
    offload_epoch_lifecycle::ScheduleInbox,
    offload_inbound::InboundPeer,
    offload_round_inbox::{EpochTopic, Receipt},
};

pub type ReplyFuture = Pin<Box<dyn Future<Output = Vec<u8>> + Send>>;

pub(crate) struct AuctionIngress {
    active: watch::Sender<Option<mpsc::Sender<InboundPeer>>>,
}

impl AuctionIngress {
    pub(crate) fn new() -> Self {
        Self {
            active: watch::Sender::new(None),
        }
    }

    /// The epoch owner publishes its inbox while it can process receipts.
    pub(crate) fn publish(&self, inbox: Option<mpsc::Sender<InboundPeer>>) {
        self.active.send_replace(inbox);
    }

    /// Route handlers retain a receiver. They never own publication or prolong the inbox sender.
    pub(crate) fn replies(&self) -> AuctionReplies {
        AuctionReplies(self.active.subscribe())
    }
}

pub struct AuctionReplies(watch::Receiver<Option<mpsc::Sender<InboundPeer>>>);

impl AuctionReplies {
    /// Accepts a request after the transport has checked the peer's selection.
    pub fn prepare(&self, topic: EpochTopic, sender: &str, payload: &[u8]) -> ReplyFuture {
        prepare_reply(&self.0, topic, sender, payload)
    }
}

fn rejected() -> ReplyFuture {
    Box::pin(ready(Receipt::Rejected.wire().to_vec()))
}

fn prepare_reply(
    active: &watch::Receiver<Option<mpsc::Sender<InboundPeer>>>,
    topic: EpochTopic,
    sender: &str,
    payload: &[u8],
) -> ReplyFuture {
    if payload.is_empty() || payload.len() > MAX_BYTES {
        return rejected();
    }
    let Some(inbox) = active.borrow().clone() else {
        return rejected();
    };
    let Ok(permit) = inbox.try_reserve() else {
        return rejected();
    };
    let bytes = Arc::from(payload);
    let (reply, receipt) = oneshot::channel();
    // A replacement may happen during the payload copy. Recheck under the
    // short publication guard before transferring the owned request.
    let published = active.borrow();
    if !published
        .as_ref()
        .is_some_and(|current| current.same_channel(&inbox))
    {
        return rejected();
    }
    permit.send(InboundPeer {
        topic,
        sender: sender.to_owned(),
        bytes,
        reply,
    });
    Box::pin(async move { receipt.await.unwrap_or(Receipt::Rejected).wire().to_vec() })
}

pub const INITIATION_TOPIC: &str = "nanofaas.oneshot.epochs.v2";

pub(crate) struct ScheduleIngress(watch::Sender<Option<ScheduleInbox>>);

impl ScheduleIngress {
    pub(crate) fn new() -> Self {
        Self(watch::Sender::new(None))
    }

    pub(crate) fn publish(&self, inbox: Option<ScheduleInbox>) {
        self.0.send_replace(inbox);
    }

    pub(crate) fn replies(&self) -> ScheduleReplies {
        ScheduleReplies(self.0.subscribe())
    }
}

pub struct ScheduleReplies(watch::Receiver<Option<ScheduleInbox>>);

impl ScheduleReplies {
    /// Accepts a request after the transport has checked the peer's selection.
    pub fn prepare(&self, sender: &str, bytes: &[u8]) -> ReplyFuture {
        let reply = self
            .0
            .borrow()
            .as_ref()
            .and_then(|inbox| inbox.enqueue(sender, bytes));
        Box::pin(async move {
            match reply {
                Some(reply) => reply.await.unwrap_or_else(|_| vec![0]),
                None => vec![0],
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_existing_route_uses_the_currently_published_inbox() {
        let ingress = AuctionIngress::new();
        let route = ingress.replies();
        let (old_sender, mut old) = mpsc::channel(1);
        let (new_sender, mut new) = mpsc::channel(1);
        ingress.publish(Some(old_sender));
        ingress.publish(Some(new_sender));

        let reply = route.prepare(EpochTopic::Readiness, "peer", &[1, 2]);
        let packet = new
            .try_recv()
            .expect("the request reaches the replacement inbox");
        assert_eq!(packet.topic, EpochTopic::Readiness);
        assert_eq!(packet.sender, "peer");
        assert_eq!(packet.bytes.as_ref(), [1, 2]);
        assert!(old.try_recv().is_err());

        ingress.publish(None);
        assert_eq!(
            route.prepare(EpochTopic::Readiness, "late", &[3]).await,
            Receipt::Rejected.wire()
        );
        drop(packet);
        assert_eq!(reply.await, Receipt::Rejected.wire());
    }
}
