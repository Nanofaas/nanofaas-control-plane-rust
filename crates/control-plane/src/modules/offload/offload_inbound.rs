//! The host's asynchronous reply channel for an incoming offload message.

use std::sync::Arc;

use tokio::sync::oneshot;

use crate::offload_round_inbox::{EpochTopic, Receipt};

pub(crate) struct InboundPeer {
    pub(crate) topic: EpochTopic,
    pub(crate) sender: String,
    pub(crate) bytes: Arc<[u8]>,
    pub(crate) reply: oneshot::Sender<Receipt>,
}
