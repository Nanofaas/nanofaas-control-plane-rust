//! Asynchronous reply channel for an incoming offload message.

use std::sync::Arc;

use tokio::sync::oneshot;

use crate::offload_round_inbox::{EpochTopic, Receipt};

pub struct InboundPeer {
    pub topic: EpochTopic,
    pub sender: String,
    pub bytes: Arc<[u8]>,
    pub reply: oneshot::Sender<Receipt>,
}
