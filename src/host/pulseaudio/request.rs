use std::{
    future::Future,
    sync::{mpsc, Arc},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use futures::task::{waker_ref, ArcWake};
use pulseaudio::{protocol::PulseError, ClientError};

struct WakeRequest(mpsc::SyncSender<()>);

impl ArcWake for WakeRequest {
    fn wake_by_ref(this: &Arc<Self>) {
        // One queued wake is enough to poll the future again.
        let _ = this.0.try_send(());
    }
}

/// Poll the reactor's reply on the calling thread and drop the request on timeout.
pub(super) fn wait<T>(
    request: impl Future<Output = Result<T, ClientError>>,
    timeout: Duration,
) -> Result<T, ClientError> {
    let start = Instant::now();
    let (sender, receiver) = mpsc::sync_channel(1);
    let wake = Arc::new(WakeRequest(sender));
    let waker = waker_ref(&wake);
    let mut context = Context::from_waker(&waker);
    let mut request = std::pin::pin!(request);
    loop {
        if let Poll::Ready(reply) = request.as_mut().poll(&mut context) {
            return reply;
        }
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() || receiver.recv_timeout(remaining).is_err() {
            return Err(ClientError::ServerError(PulseError::Timeout));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalled_request_times_out_and_a_woken_request_completes() {
        assert!(matches!(
            wait::<()>(std::future::pending(), Duration::from_millis(5)),
            Err(ClientError::ServerError(PulseError::Timeout))
        ));
        let mut first = true;
        let reply = std::future::poll_fn(|cx| {
            if std::mem::take(&mut first) {
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(Ok(42))
            }
        });
        assert_eq!(wait(reply, Duration::from_secs(2)).unwrap(), 42);
    }
}
