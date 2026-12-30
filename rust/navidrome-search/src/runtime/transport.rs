use super::Submission;
use axum::{extract::ConnectInfo, serve::Listener, Router};
use hyper::service::{service_fn, Service};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};

#[derive(Clone)]
pub(super) struct Peer {
    pub address: SocketAddr,
    pending: Arc<Mutex<Option<Submission>>>,
}
impl Peer {
    pub fn arm(&self, submission: Submission) -> bool {
        let Ok(mut slot) = self.pending.lock() else {
            return false;
        };
        if slot.is_some() {
            return false;
        }
        *slot = Some(submission);
        true
    }
}
struct Stream {
    rejected: usize,
    socket: TcpStream,
    peer: Peer,
}
pub(super) async fn serve(
    mut listener: TcpListener,
    app: Router,
    shutdown: impl Future<Output = ()>,
    shutdown_timeout: Duration,
) -> tokio::time::Instant {
    let mut connections = tokio::task::JoinSet::new();
    let (drain, _) = tokio::sync::watch::channel(());
    let service = TowerToHyperService::new(app);
    tokio::pin!(shutdown);
    loop {
        let (socket, address) = tokio::select! {
            biased;
            _ = &mut shutdown => break,
            _ = connections.join_next(), if !connections.is_empty() => continue,
            accepted = Listener::accept(&mut listener) => accepted,
        };
        if socket.set_nodelay(true).is_err() {
            continue;
        }
        let peer = Peer {
            address,
            pending: Arc::default(),
        };
        let stream = Stream {
            rejected: 0,
            socket,
            peer: peer.clone(),
        };
        let service = service.clone();
        let mut draining = drain.subscribe();
        connections.spawn(async move {
            let handler = service_fn(move |mut request| {
                request.extensions_mut().insert(ConnectInfo(peer.address));
                request.extensions_mut().insert(ConnectInfo(peer.clone()));
                service.call(request)
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), handler);
            tokio::pin!(connection);
            tokio::select! {
                biased;
                _ = draining.changed() => {
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                }
                _ = &mut connection => {}
            }
        });
    }
    drop(listener);
    let deadline = tokio::time::Instant::now() + shutdown_timeout;
    drop(drain);
    while !connections.is_empty() {
        if tokio::time::timeout_at(deadline, connections.join_next())
            .await
            .is_err()
        {
            connections.abort_all();
            break;
        }
    }
    deadline
}
impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}
impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let stream = self.get_mut();
        let mut pending = stream
            .peer
            .pending
            .lock()
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        let Some(submission) = pending.as_ref() else {
            return Pin::new(&mut stream.socket).poll_write(cx, bytes);
        };
        let result = first_write(
            Pin::new(&mut stream.socket),
            cx,
            bytes,
            &mut stream.rejected,
            submission.deadline,
            |send| submission.commit(send),
        );
        if matches!(result, Poll::Ready(Ok(count)) if count > 0) {
            pending.take();
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

// No original bytes have been accepted yet. Finish a standalone 503 even
// across short writes, then force the HTTP/1 connection closed.
fn reject_first_write(
    mut socket: Pin<&mut impl AsyncWrite>,
    cx: &mut Context<'_>,
    sent: &mut usize,
) -> Poll<io::Result<usize>> {
    const FAILURE: &[u8] =
        b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
    while *sent < FAILURE.len() {
        let n = std::task::ready!(socket.as_mut().poll_write(cx, &FAILURE[*sent..]))?;
        if n == 0 {
            return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
        }
        *sent += n;
    }
    Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
}

fn first_write(
    mut socket: Pin<&mut impl AsyncWrite>,
    cx: &mut Context<'_>,
    bytes: &[u8],
    rejected: &mut usize,
    deadline: Option<std::time::Instant>,
    commit: impl FnOnce(&mut dyn FnMut() -> io::Result<()>) -> bool,
) -> Poll<io::Result<usize>> {
    let expired = || deadline.is_some_and(|end| std::time::Instant::now() >= end);
    let mut result = Poll::Pending;
    if expired()
        || !commit(&mut || {
            if expired() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            result = socket.as_mut().poll_write(cx, bytes);
            Ok(())
        })
    {
        if expired() {
            return reject_first_write(socket, cx, rejected);
        }
        return Poll::Ready(Err(io::ErrorKind::PermissionDenied.into()));
    }
    result
}

#[tokio::test]
async fn delayed_first_write_replaces_success_with_503() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut tx, mut rx) = tokio::io::duplex(128);
    tx.write_all(&[0; 128]).await.unwrap();
    let end = std::time::Instant::now() + search_runtime::Budget::HARD;
    let mut rejected = 0;
    let mut poll = |cx: &mut Context<'_>| {
        first_write(
            Pin::new(&mut tx),
            cx,
            b"HTTP/1.1 200 OK",
            &mut rejected,
            Some(end),
            |send| send().is_ok(),
        )
    };
    assert!(poll(&mut Context::from_waker(std::task::Waker::noop())).is_pending());
    tokio::time::sleep(Duration::from_millis(120)).await;
    rx.read_exact(&mut [0; 128]).await.unwrap();
    assert!(std::future::poll_fn(poll).await.is_err());
    drop(tx);
    let mut received = String::new();
    rx.read_to_string(&mut received).await.unwrap();
    assert!(received.starts_with("HTTP/1.1 503"));
    assert!(!received.contains("200 OK"));
}
