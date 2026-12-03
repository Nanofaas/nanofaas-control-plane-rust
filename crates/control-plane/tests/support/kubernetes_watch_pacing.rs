//! Focused tests for the shared facade's watch-only response-body pacing.
//!
//! These exercise frames, clean EOF, error frames and cancellation without a
//! real client or an extra `Client::new` buffer. The end-to-end observer tests
//! additionally exercise the paced client path and cancellation during the
//! delayed clean EOF.

#![allow(dead_code)]

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::task::noop_waker_ref;
use hyper::body::{Body as HttpBody, Bytes, Frame, SizeHint};
use kube::client::Body;

use crate::kubernetes_client::PacedWatchBody;

fn poll_body<B>(
    body: &mut PacedWatchBody<B>,
    cx: &mut Context<'_>,
) -> Poll<Option<Result<Frame<Bytes>, kube::Error>>>
where
    B: HttpBody<Data = Bytes, Error = kube::Error> + Unpin,
{
    Pin::new(body).poll_frame(cx)
}

#[tokio::test]
async fn watch_frames_are_forwarded_and_clean_eof_is_delayed() {
    tokio::time::pause();
    let mut body = PacedWatchBody::new(Body::from(Bytes::from_static(b"event\n")), true);
    let waker = noop_waker_ref();
    let mut cx = Context::from_waker(waker);

    match poll_body(&mut body, &mut cx) {
        Poll::Ready(Some(Ok(frame))) => {
            assert_eq!(
                frame.into_data().expect("data frame"),
                Bytes::from_static(b"event\n")
            );
        }
        _ => panic!("expected a forwarded data frame"),
    }

    assert!(
        matches!(poll_body(&mut body, &mut cx), Poll::Pending),
        "clean EOF must be delayed"
    );
    tokio::time::advance(Duration::from_millis(500)).await;
    assert!(
        matches!(poll_body(&mut body, &mut cx), Poll::Pending),
        "the 1 s pacing window is not complete"
    );
    tokio::time::advance(Duration::from_millis(600)).await;
    assert!(
        matches!(poll_body(&mut body, &mut cx), Poll::Ready(None)),
        "clean EOF is exposed after the pacing window"
    );
}

#[tokio::test]
async fn non_watch_body_is_not_delayed() {
    let mut body = PacedWatchBody::new(Body::from(Bytes::from_static(b"management")), false);
    let waker = noop_waker_ref();
    let mut cx = Context::from_waker(waker);

    match poll_body(&mut body, &mut cx) {
        Poll::Ready(Some(Ok(frame))) => {
            assert_eq!(
                frame.into_data().expect("data frame"),
                Bytes::from_static(b"management")
            );
        }
        _ => panic!("expected a forwarded data frame"),
    }
    assert!(
        matches!(poll_body(&mut body, &mut cx), Poll::Ready(None)),
        "ordinary bodies must end without the watch EOF delay"
    );
}

struct ErrorThenEof {
    errored: bool,
}

impl HttpBody for ErrorThenEof {
    type Data = Bytes;
    type Error = kube::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.as_mut().get_mut();
        if !this.errored {
            this.errored = true;
            Poll::Ready(Some(Err(kube::Error::Service(Box::new(
                std::io::Error::other("synthetic body error"),
            )))))
        } else {
            Poll::Ready(None)
        }
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }

    fn is_end_stream(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn error_frame_disables_the_eof_delay() {
    tokio::time::pause();
    let mut body = PacedWatchBody::new(ErrorThenEof { errored: false }, true);
    let waker = noop_waker_ref();
    let mut cx = Context::from_waker(waker);

    match poll_body(&mut body, &mut cx) {
        Poll::Ready(Some(Err(error))) => {
            assert!(matches!(error, kube::Error::Service(_)));
        }
        _ => panic!("expected the body error to be preserved"),
    }
    assert!(
        matches!(poll_body(&mut body, &mut cx), Poll::Ready(None)),
        "an error frame must disable the clean-EOF delay"
    );
}

#[tokio::test]
async fn dropping_the_body_cancels_the_pending_eof_delay() {
    tokio::time::pause();
    let mut body = PacedWatchBody::new(Body::from(Bytes::from_static(b"event\n")), true);
    let waker = noop_waker_ref();
    let mut cx = Context::from_waker(waker);

    assert!(matches!(
        poll_body(&mut body, &mut cx),
        Poll::Ready(Some(Ok(_)))
    ));
    assert!(matches!(poll_body(&mut body, &mut cx), Poll::Pending));
    drop(body);

    // Advancing beyond the pacing window after the drop must not panic or
    // require the dropped body: the owned Sleep was cancelled with the body.
    tokio::time::advance(Duration::from_millis(1_200)).await;
}
