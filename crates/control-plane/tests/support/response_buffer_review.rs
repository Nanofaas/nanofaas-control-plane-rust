//! Deterministic upstream frames through the actual response collector.
use super::*;
use hyper::body::{Body, Frame};
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};

struct Frames(VecDeque<Bytes>);

impl Body for Frames {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.pop_front().map(|bytes| Ok(Frame::data(bytes))))
    }
}

fn response(chunks: &[usize]) -> hyper::Response<Frames> {
    hyper::Response::new(Frames(
        chunks.iter().map(|n| Bytes::from(vec![b'x'; *n])).collect(),
    ))
}

#[tokio::test]
async fn non_power_of_two_response_cap_bounds_requested_buffer_capacity() {
    let body = read_response_body(response(&[600, 400]).into_body(), 1000)
        .await
        .unwrap();
    assert_eq!(body, vec![b'x'; 1000]);
    assert!(
        body.capacity() <= 1000,
        "capacity {} exceeds body cap",
        body.capacity()
    );
}

#[tokio::test]
async fn response_collector_keeps_empty_and_oversize_behavior() {
    let empty = read_response_body(response(&[]).into_body(), 1000)
        .await
        .unwrap();
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.capacity(), 0);
    assert_eq!(
        read_response_body(response(&[600, 401]).into_body(), 1000)
            .await
            .unwrap_err(),
        "upstream response body exceeded 1000 bytes"
    );
}
