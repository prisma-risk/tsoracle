//
//  ░▀█▀░█▀▀░█▀█░█▀▄░█▀█░█▀▀░█░░░█▀▀
//  ░░█░░▀▀█░█░█░█▀▄░█▀█░█░░░█░░░█▀▀
//  ░░▀░░▀▀▀░▀▀▀░▀░▀░▀░▀░▀▀▀░▀▀▀░▀▀▀
//
//  tsoracle — Distributed Timestamp Oracle
//  https://www.tsoracle.rs
//
//  Copyright (c) 2026 PrismaRisk Inc.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

//! Bound the time a server task waits for connections to drain.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};
use tokio_stream::{Stream, StreamExt};
use tonic::transport::server::{Connected, TcpConnectInfo};

/// A connection that never sends the HTTP/2 preface can block tonic's drain indefinitely.
const SERVER_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Wait for a server task after requesting shutdown. Reap it if the grace period expires.
/// A cancellation requested here returns `Ok(None)`. A panic still returns an error.
pub async fn drain_server_task<T>(
    task: &mut JoinHandle<T>,
    component: &'static str,
) -> Result<Option<T>, JoinError> {
    match drain_within_grace(&mut *task, component).await {
        Some(result) => result.map(Some),
        None => {
            task.abort();
            match task.await {
                Err(error) if error.is_cancelled() => Ok(None),
                result => result.map(Some),
            }
        }
    }
}

pub(crate) async fn drain_within_grace<F: Future>(
    drain: F,
    _component: &'static str,
) -> Option<F::Output> {
    match tokio::time::timeout(SERVER_SHUTDOWN_GRACE, drain).await {
        Ok(result) => Some(result),
        Err(_) => {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                component = _component,
                "server did not stop within the shutdown grace; aborting it"
            );
            None
        }
    }
}

/// Owns the server task so cancellation of its supervisor also aborts the server.
pub struct ServerTask<T>(JoinHandle<T>);

impl<T: Send + 'static> ServerTask<T> {
    pub fn spawn(serve: impl Future<Output = T> + Send + 'static) -> Self {
        Self(tokio::spawn(serve))
    }

    pub async fn join(&mut self) -> Result<T, JoinError> {
        (&mut self.0).await
    }

    pub async fn drain(&mut self, component: &'static str) -> Result<Option<T>, JoinError> {
        drain_server_task(&mut self.0, component).await
    }
}

impl<T> Drop for ServerTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Close silent sockets when their incoming stream is dropped. Tonic spawns each connection in
/// its own task, so ending the serve task alone cannot close a socket waiting for its first byte.
/// Once a peer sends data, tonic retains ownership of its connection and can drain active RPCs.
pub fn close_silent_on_drop(
    incoming: impl Stream<Item = io::Result<TcpStream>>,
) -> impl Stream<Item = io::Result<impl AsyncRead + AsyncWrite + Connected + Unpin + Send>> {
    let (active, _) = watch::channel(());
    incoming.map(move |socket| {
        let mut closed = active.subscribe();
        socket.map(|socket| SilentConnection {
            socket,
            closed: Some(Box::pin(async move {
                let _ = closed.changed().await;
            })),
        })
    })
}

struct SilentConnection {
    socket: TcpStream,
    closed: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl Connected for SilentConnection {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.socket.connect_info()
    }
}

impl AsyncRead for SilentConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Some(closed) = &mut self.closed
            && closed.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
        }
        let before = buf.filled().len();
        let result = Pin::new(&mut self.socket).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.closed = None;
        }
        result
    }
}

impl AsyncWrite for SilentConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}
