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
            socket,
            peer: peer.clone(),
        };
        let service = service.clone();
        let mut draining = drain.subscribe();
        connections.spawn(async move {
            let handler = service_fn(move |mut request| {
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
        let mut write = || Pin::new(&mut stream.socket).poll_write(cx, bytes);
        let Some(submission) = pending.as_ref() else {
            return write();
        };
        let mut result = Poll::Pending;
        if !submission.commit(|| {
            result = write();
            Ok(())
        }) {
            return Poll::Ready(Err(io::ErrorKind::PermissionDenied.into()));
        }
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
