//! Connect a selected peer's application request to the one-shot owner.

use std::{future::ready, sync::Arc, time::Duration};

use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    offload_auction_codec::MAX_BYTES,
    offload_round_inbox::{EpochTopic, InboundPeer, Receipt},
    p2p_membership_service::{ApplicationRoute, ReplyFuture},
    p2p_membership_sync::Member,
};

#[cfg(test)]
pub(crate) const TOPIC: &str = EpochTopic::Auction.wire();
#[cfg(test)]
pub(crate) const READY_TOPIC: &str = EpochTopic::Readiness.wire();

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

    #[cfg(test)]
    pub(crate) fn route(
        &self,
        selected: impl Fn(&Arc<Member>) -> bool + Send + Sync + 'static,
        wait: Duration,
    ) -> ApplicationRoute {
        self.route_for(EpochTopic::Auction, selected, wait)
    }

    #[cfg(test)]
    pub(crate) fn readiness_route(
        &self,
        selected: impl Fn(&Arc<Member>) -> bool + Send + Sync + 'static,
        wait: Duration,
    ) -> ApplicationRoute {
        self.route_for(EpochTopic::Readiness, selected, wait)
    }

    pub(crate) fn route_for(
        &self,
        topic: EpochTopic,
        selected: impl Fn(&Arc<Member>) -> bool + Send + Sync + 'static,
        wait: Duration,
    ) -> ApplicationRoute {
        let active = self.active.subscribe();
        ApplicationRoute::deferred(topic.wire(), wait, move |member, payload| {
            if !selected(member) {
                return None;
            }
            Some(prepare_reply(&active, topic, member, payload))
        })
    }
}

fn rejected() -> ReplyFuture {
    Box::pin(ready(Receipt::Rejected.wire().to_vec()))
}

fn prepare_reply(
    active: &watch::Receiver<Option<mpsc::Sender<InboundPeer>>>,
    topic: EpochTopic,
    member: &Member,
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
        sender: member.id.clone(),
        bytes,
        reply,
    });
    Box::pin(async move { receipt.await.unwrap_or(Receipt::Rejected).wire().to_vec() })
}

#[cfg(feature = "offload-runtime-preview")]
pub(crate) const INITIATION_TOPIC: &str = "nanofaas.oneshot.epochs.v2";

#[cfg(feature = "offload-runtime-preview")]
pub(crate) struct ScheduleIngress(
    watch::Sender<Option<crate::offload_epoch_lifecycle::ScheduleInbox>>,
);

#[cfg(feature = "offload-runtime-preview")]
impl ScheduleIngress {
    pub(crate) fn new() -> Self {
        Self(watch::Sender::new(None))
    }

    pub(crate) fn publish(&self, inbox: Option<crate::offload_epoch_lifecycle::ScheduleInbox>) {
        self.0.send_replace(inbox);
    }

    pub(crate) fn route(
        &self,
        selected: impl Fn(&Arc<Member>) -> bool + Send + Sync + 'static,
        wait: Duration,
    ) -> ApplicationRoute {
        let published = self.0.subscribe();
        ApplicationRoute::deferred(INITIATION_TOPIC, wait, move |member, bytes| {
            if !selected(member) {
                return None;
            }
            let reply = published
                .borrow()
                .as_ref()
                .and_then(|inbox| inbox.enqueue(&member.id, bytes));
            Some(Box::pin(async move {
                match reply {
                    Some(reply) => reply.await.unwrap_or_else(|_| vec![0]),
                    None => vec![0],
                }
            }))
        })
    }
}
