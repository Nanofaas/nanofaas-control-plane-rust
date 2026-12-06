//! Bounded request admission and correlation owned by the membership task.

use std::{collections::BTreeMap, future::pending, io, sync::Arc, time::Duration};

use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    time::{Instant, sleep_until, timeout_at},
};

use crate::{
    generation::format_uuid_v4,
    p2p_application_envelope::{self, ApplicationMessage},
    p2p_frame::MAX_PAYLOAD_BYTES,
    p2p_membership_sync::Member,
};

const REQUEST_LIMIT: usize = 4;
type Answer = oneshot::Sender<io::Result<Vec<u8>>>;

#[derive(Clone)]
pub(crate) struct ApplicationClient {
    commands: mpsc::Sender<Command>,
    slots: Arc<Semaphore>,
    canceled: Arc<Notify>,
}

impl ApplicationClient {
    // The local peer-information poller will consume this private entry point.
    pub(crate) async fn request(
        &self,
        peer: &str,
        topic: &str,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> io::Result<Vec<u8>> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid P2P deadline"))?;
        if payload.len() > MAX_PAYLOAD_BYTES as usize
            || topic.len() > usize::from(u16::MAX)
            || peer.len() > usize::from(u16::MAX)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "P2P request too large",
            ));
        }
        let permit = Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| busy())?;
        let (answer, response) = oneshot::channel();
        self.commands
            .try_send(Command {
                peer: peer.into(),
                topic: topic.into(),
                payload,
                deadline,
                answer,
                permit: Arc::new(permit),
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Closed(_) => closed(),
                mpsc::error::TrySendError::Full(_) => busy(),
            })?;
        let mut reply = WaitingReply {
            response,
            canceled: Arc::clone(&self.canceled),
        };
        timeout_at(deadline, &mut reply.response)
            .await
            .map_err(|_| timed_out())?
            .map_err(|_| closed())?
    }
}

struct WaitingReply {
    response: oneshot::Receiver<io::Result<Vec<u8>>>,
    canceled: Arc<Notify>,
}

impl Drop for WaitingReply {
    fn drop(&mut self) {
        self.response.close();
        self.canceled.notify_one();
    }
}

pub(crate) struct Command {
    pub(crate) peer: String,
    topic: String,
    payload: Vec<u8>,
    deadline: Instant,
    answer: Answer,
    permit: Arc<OwnedSemaphorePermit>,
}

impl Command {
    pub(crate) fn unknown_peer(self) {
        let _ = self.answer.send(Err(io::Error::new(
            io::ErrorKind::NotFound,
            "P2P member is unavailable",
        )));
    }

    pub(crate) fn unavailable(self) {
        let _ = self.answer.send(Err(participation_isolated()));
    }
}

pub(crate) struct OutboundRequest {
    pub(crate) correlation: String,
    pub(crate) bytes: Vec<u8>,
    pub(crate) deadline: Instant,
    pub(crate) permit: Arc<OwnedSemaphorePermit>,
}

struct Pending {
    member: Arc<Member>,
    deadline: Instant,
    answer: Answer,
    _permit: Arc<OwnedSemaphorePermit>,
}

pub(crate) struct ApplicationRequests {
    pub(crate) commands: mpsc::Receiver<Command>,
    pub(crate) canceled: Arc<Notify>,
    pending: BTreeMap<String, Pending>,
}

impl ApplicationRequests {
    pub(crate) fn new() -> (ApplicationClient, Self) {
        let (requests, commands) = mpsc::channel(REQUEST_LIMIT);
        let canceled = Arc::new(Notify::new());
        (
            ApplicationClient {
                commands: requests,
                slots: Arc::new(Semaphore::new(REQUEST_LIMIT)),
                canceled: Arc::clone(&canceled),
            },
            Self {
                commands,
                canceled,
                pending: BTreeMap::new(),
            },
        )
    }

    pub(crate) fn begin(
        &mut self,
        command: Command,
        member: Arc<Member>,
        sender: &str,
    ) -> Option<OutboundRequest> {
        if command.answer.is_closed() {
            return None;
        }
        if command.deadline <= Instant::now() {
            let _ = command.answer.send(Err(timed_out()));
            return None;
        }
        let correlation = format_uuid_v4(rand::random());
        let bytes = match p2p_application_envelope::encode(
            sender,
            ApplicationMessage::Request {
                topic: &command.topic,
                correlation: &correlation,
            },
            &command.payload,
        ) {
            Ok(bytes) => bytes,
            Err(error) => {
                let _ = command.answer.send(Err(error));
                return None;
            }
        };
        let request = OutboundRequest {
            correlation: correlation.clone(),
            bytes,
            deadline: command.deadline,
            permit: Arc::clone(&command.permit),
        };
        self.pending.insert(
            correlation,
            Pending {
                member,
                deadline: command.deadline,
                answer: command.answer,
                _permit: command.permit,
            },
        );
        Some(request)
    }

    pub(crate) fn complete(&mut self, correlation: &str, member: &Arc<Member>, payload: &[u8]) {
        if self.pending.get(correlation).is_some_and(|request| {
            Arc::ptr_eq(&request.member, member)
                && request.deadline > Instant::now()
                && !request.answer.is_closed()
        }) {
            let request = self
                .pending
                .remove(correlation)
                .expect("pending request was found");
            let _ = request.answer.send(Ok(payload.to_vec()));
        }
    }

    pub(crate) fn failed(&mut self, correlation: &str, error: io::Error) {
        if let Some(request) = self.pending.remove(correlation) {
            let _ = request.answer.send(Err(error));
        }
    }

    pub(crate) fn expire(&mut self) {
        let now = Instant::now();
        for (_, request) in self.pending.extract_if(.., |_, request| {
            request.answer.is_closed() || request.deadline <= now
        }) {
            let _ = request.answer.send(Err(timed_out()));
        }
    }

    /// Cancel queued and pending work without closing the command channel:
    /// reentry keeps the same client and admits new request generations.
    pub(crate) fn suspend(&mut self) {
        for (_, request) in std::mem::take(&mut self.pending) {
            let _ = request.answer.send(Err(participation_isolated()));
        }
        // Drain the queue as it stood at the cutover. Concurrent sends
        // cannot extend the transition; the isolated owner rejects them.
        for _ in 0..self.commands.len() {
            if let Ok(command) = self.commands.try_recv() {
                command.unavailable();
            }
        }
    }

    pub(crate) fn close(&mut self) {
        self.commands.close();
        while self.commands.try_recv().is_ok() {}
        self.pending.clear();
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.pending.values().map(|request| request.deadline).min()
    }
}

pub(crate) async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        sleep_until(deadline).await;
    } else {
        pending::<()>().await;
    }
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "P2P request timed out")
}

fn participation_isolated() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "P2P participation is isolated")
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "P2P application owner closed")
}

fn busy() -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        "P2P request capacity is occupied",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer() -> Arc<Member> {
        Arc::new(Member {
            id: "peer".into(),
            address: "127.0.0.1:7201".into(),
            namespace: "default".into(),
            alias: None,
        })
    }

    async fn dispatch(
        client: &ApplicationClient,
        requests: &mut ApplicationRequests,
        peer: Arc<Member>,
    ) -> (
        tokio::task::JoinHandle<io::Result<Vec<u8>>>,
        OutboundRequest,
    ) {
        let client = client.clone();
        let caller = tokio::spawn(async move {
            client
                .request("peer", "fixture", Vec::new(), Duration::from_secs(30))
                .await
        });
        let command = requests.commands.recv().await.unwrap();
        (
            caller,
            requests.begin(command, peer, "127.0.0.1:7202").unwrap(),
        )
    }

    #[tokio::test]
    async fn only_a_current_member_and_its_correlation_complete_the_request() {
        let (client, mut requests) = ApplicationRequests::new();
        let member = peer();
        let (caller, physical) = dispatch(&client, &mut requests, Arc::clone(&member)).await;
        requests.complete("different", &member, b"wrong correlation");
        requests.complete(&physical.correlation, &peer(), b"replaced member");
        assert_eq!(requests.pending.len(), 1);
        requests.complete(&physical.correlation, &member, b"expected");
        requests.complete(&physical.correlation, &member, b"duplicate");
        assert_eq!(caller.await.unwrap().unwrap(), b"expected");
        assert!(requests.pending.is_empty());
    }

    #[tokio::test]
    async fn suspension_cancels_pending_and_queued_requests_and_keeps_the_client_open() {
        let (client, mut requests) = ApplicationRequests::new();
        let member = peer();
        let (pending_caller, physical) =
            dispatch(&client, &mut requests, Arc::clone(&member)).await;

        let permit = Arc::clone(&client.slots).try_acquire_owned().unwrap();
        let (answer, queued_response) = oneshot::channel();
        client
            .commands
            .try_send(Command {
                peer: "peer".into(),
                topic: "fixture".into(),
                payload: Vec::new(),
                deadline: Instant::now() + Duration::from_secs(30),
                answer,
                permit: Arc::new(permit),
            })
            .unwrap();

        requests.suspend();
        assert_eq!(
            pending_caller.await.unwrap().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        assert_eq!(
            queued_response.await.unwrap().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        drop(physical);
        let (replacement, _) = dispatch(&client, &mut requests, member).await;
        requests.close();
        assert_eq!(
            replacement.await.unwrap().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn caller_cancellation_keeps_the_budget_until_the_physical_send_releases_it() {
        let (client, mut requests) = ApplicationRequests::new();
        let mut calls = Vec::new();
        for _ in 0..REQUEST_LIMIT {
            calls.push(dispatch(&client, &mut requests, peer()).await);
        }
        let (caller, physical) = calls.pop().unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        requests.expire();
        assert_eq!(requests.pending.len(), REQUEST_LIMIT - 1);
        assert_eq!(
            client
                .request("peer", "fixture", Vec::new(), Duration::from_secs(30))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        drop(physical);
        let (replacement, _) = dispatch(&client, &mut requests, peer()).await;
        requests.close();
        assert_eq!(
            replacement.await.unwrap().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        for (caller, _) in calls {
            assert_eq!(
                caller.await.unwrap().unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
        }
    }
}
