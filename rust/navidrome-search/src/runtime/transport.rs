use super::Submission;
use axum::extract::connect_info::Connected;
use axum::serve::{IncomingStream, Listener};
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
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
pub(super) struct Incoming(pub TcpListener);
pub(super) struct Stream {
    socket: TcpStream,
    peer: Peer,
}
impl Connected<IncomingStream<'_, Incoming>> for Peer {
    fn connect_info(stream: IncomingStream<'_, Incoming>) -> Self {
        stream.io().peer.clone()
    }
}
impl Listener for Incoming {
    type Io = Stream;
    type Addr = SocketAddr;
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
    async fn accept(&mut self) -> (Stream, SocketAddr) {
        let (socket, address) = Listener::accept(&mut self.0).await;
        let peer = Peer {
            address,
            pending: Arc::default(),
        };
        (Stream { socket, peer }, address)
    }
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
