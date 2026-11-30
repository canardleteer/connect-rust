use core::{
    cell::Cell,
    future::ready,
    task::{Context, Waker},
};

use super::*;

#[test]
fn write_failure_keeps_a_partially_read_head() {
    let polls = Cell::new(0);
    let head = poll_fn(|cx| {
        let count = polls.get();
        polls.set(count + 1);
        if count == 0 {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Ok(200))
        }
    });
    let send = ready(Err(BodyError::Transport(TransportError::Io(
        Error::Capacity,
    ))));
    let mut exchange = pin!(exchange_head(send, head, body_write_failed));
    let result = exchange
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(result, Poll::Ready(Ok(200))));
    assert_eq!(polls.get(), 2);
}
