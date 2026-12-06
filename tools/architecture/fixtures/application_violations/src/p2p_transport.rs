use crate::p2p_frame::Frame;

pub(crate) fn receive() -> Frame {
    Frame
}

#[cfg(test)]
use crate::p2p_membership_service::Membership;
