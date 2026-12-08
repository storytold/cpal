use std::{
    future::Future,
    net::Shutdown,
    os::unix::net::UnixStream,
    pin::Pin,
    sync::{mpsc, Arc, Mutex, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use futures::task::{waker_ref, ArcWake};
use futures::{
    channel::oneshot,
    future::{select, Shared},
    FutureExt,
};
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
    poll_for(std::pin::pin!(request), timeout)
        .unwrap_or(Err(ClientError::ServerError(PulseError::Timeout)))
}

/// Stop polling at the deadline without cancelling the caller's future.
fn poll_for<F: Future>(mut request: Pin<&mut F>, timeout: Duration) -> Option<F::Output> {
    let start = Instant::now();
    let (sender, receiver) = mpsc::sync_channel(1);
    let wake = Arc::new(WakeRequest(sender));
    let waker = waker_ref(&wake);
    let mut context = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(reply) = request.as_mut().poll(&mut context) {
            return Some(reply);
        }
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() || receiver.recv_timeout(remaining).is_err() {
            return None;
        }
    }
}

/// A stream creation reply carries ownership of the server stream. If the
/// caller times out, finish receiving that handle and drop it to send Delete.
#[derive(Debug)]
pub struct StreamRequests {
    socket: UnixStream,
    pending: Mutex<Vec<Weak<()>>>,
    closed: Shared<oneshot::Receiver<()>>,
    _close_on_drop: oneshot::Sender<()>,
}

impl Drop for StreamRequests {
    fn drop(&mut self) {
        // Dropping the last client sender does not wake a reactor blocked in poll.
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}

impl StreamRequests {
    pub(super) fn new(socket: UnixStream) -> Self {
        let (close, closed) = oneshot::channel();
        Self {
            socket,
            pending: Mutex::default(),
            closed: closed.shared(),
            _close_on_drop: close,
        }
    }

    pub(super) fn create<T>(
        &self,
        request: impl Future<Output = Result<T, ClientError>> + Send + 'static,
        timeout: Duration,
    ) -> Result<T, ClientError> {
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.retain(|lease| lease.strong_count() != 0);
            if !pending.is_empty() {
                return Err(ClientError::ServerError(PulseError::Busy));
            }
        }
        let mut request = Box::pin(request);
        if let Some(reply) = poll_for(request.as_mut(), timeout) {
            return reply;
        }
        // Retries on this connection wait for the outstanding replies. Healthy
        // connections create no cleanup threads and independent streams can open concurrently.
        let lease = Arc::new(());
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::downgrade(&lease));
        let closed = self.closed.clone();
        std::thread::Builder::new()
            .name("cpal-pulse-cleanup".into())
            .spawn(move || {
                drop(futures::executor::block_on(select(request, closed)));
                drop(lease);
            })?;
        Err(ClientError::ServerError(PulseError::Timeout))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_connection_owner_wakes_reactor_on_idle_socket() {
        use std::io::Read;
        let (socket, mut server) = UnixStream::pair().unwrap();
        let _reactor_socket = socket.try_clone().unwrap();
        let owner = Arc::new(StreamRequests::new(socket));
        let device = owner.clone();
        drop(owner);
        server.set_nonblocking(true).unwrap();
        let mut byte = [0];
        assert_eq!(
            server.read(&mut byte).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        drop(device);
        assert_eq!(server.read(&mut byte).unwrap(), 0);
    }

    #[test]
    fn late_stream_reply_is_received_and_dropped_after_timeout() {
        struct StreamHandle(mpsc::Sender<()>);
        impl Drop for StreamHandle {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }
        let (socket, _peer) = UnixStream::pair().unwrap();
        let requests = StreamRequests::new(socket);
        let (server, reply) = oneshot::channel();
        let (deleted, observed) = mpsc::channel();
        let create = async move { reply.await.map_err(|_| ClientError::Disconnected) };
        assert!(matches!(
            requests.create(create, Duration::ZERO),
            Err(ClientError::ServerError(PulseError::Timeout))
        ));
        assert!(matches!(
            requests.create(std::future::ready(Ok(())), Duration::ZERO),
            Err(ClientError::ServerError(PulseError::Busy))
        ));
        assert!(server.send(StreamHandle(deleted)).is_ok());
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn dropping_connection_releases_a_permanently_stalled_creation() {
        let (socket, _peer) = UnixStream::pair().unwrap();
        let requests = StreamRequests::new(socket);
        let (server, reply) = oneshot::channel::<()>();
        let create = async move { reply.await.map_err(|_| ClientError::Disconnected) };
        assert!(requests.create(create, Duration::ZERO).is_err());
        drop(requests);
        let (done, observed) = mpsc::channel();
        std::thread::spawn(move || {
            let mut server = server;
            futures::executor::block_on(server.cancellation());
            let _ = done.send(());
        });
        observed.recv_timeout(Duration::from_secs(5)).unwrap();
    }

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
