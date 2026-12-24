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

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinHandle};
use tokio_stream::wrappers::WatchStream;
use tokio_stream::{Stream, StreamExt};
use tonic::body::Body;
use tonic::codegen::{BoxFuture, Service, http};
use tonic::service::Routes;
use tonic::transport::Server;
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
                "server did not stop within the shutdown grace; forcing shutdown"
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shutdown {
    Running,
    Draining,
    Closing,
}

/// Serve gRPC with a bounded drain. The server owns the shutdown signal for accepted sockets
/// and requests. Tonic can drop the listener as soon as it starts its graceful shutdown.
pub async fn serve_with_connection_shutdown(
    server: Server,
    routes: Routes,
    incoming: impl Stream<Item = io::Result<TcpStream>>,
    shutdown: impl Future<Output = ()>,
    component: &'static str,
) -> Result<(), tonic::transport::Error> {
    let (signal, state) = watch::channel(Shutdown::Running);
    let (stop, stopped) = oneshot::channel();
    let result = {
        let incoming = incoming.map(|socket| {
            socket.map(|socket| Connection {
                socket,
                shutdown: WatchStream::new(state.clone()),
                phase: Shutdown::Running,
                received_data: false,
            })
        });
        let routes = ShutdownRoutes {
            routes: routes.prepare(),
            shutdown: state.clone(),
        };
        let serve = server.serve_with_incoming_shutdown(routes, incoming, async {
            let _ = stopped.await;
        });
        tokio::pin!(serve);
        tokio::select! {
            result = &mut serve => result,
            () = shutdown => {
                signal.send_replace(Shutdown::Draining);
                let _ = stop.send(());
                match drain_within_grace(&mut serve, component).await {
                    Some(result) => result,
                    None => {
                        signal.send_replace(Shutdown::Closing);
                        serve.await
                    }
                }
            }
        }
    };
    drop(state);
    // Hyper can run request futures in tasks separate from the connection. Wait until both
    // have dropped their state, including on an early return from the serve future.
    signal.send_replace(Shutdown::Closing);
    signal.closed().await;
    result
}

#[derive(Clone)]
struct ShutdownRoutes {
    routes: Routes,
    shutdown: watch::Receiver<Shutdown>,
}

impl Service<http::Request<Body>> for ShutdownRoutes {
    type Response = http::Response<ShutdownBody>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Service::<http::Request<Body>>::poll_ready(&mut self.routes, cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let mut shutdown = self.shutdown.clone();
        let response = self.routes.call(request);
        Box::pin(async move {
            let response = tokio::select! {
                biased;
                () = async { let _ = shutdown.wait_for(|phase| *phase == Shutdown::Closing).await; } => {
                    tonic::Status::unavailable("server is stopping").into_http()
                }
                result = response => result?,
            };
            Ok(response.map(|body| ShutdownBody {
                body,
                _shutdown: shutdown,
            }))
        })
    }
}

struct ShutdownBody {
    body: Body,
    _shutdown: watch::Receiver<Shutdown>,
}

impl http_body::Body for ShutdownBody {
    type Data = <Body as http_body::Body>::Data;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}

struct Connection {
    socket: TcpStream,
    shutdown: WatchStream<Shutdown>,
    phase: Shutdown,
    received_data: bool,
}

impl Connection {
    fn check_shutdown(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        while let Poll::Ready(phase) = Pin::new(&mut self.shutdown).poll_next(cx) {
            self.phase = phase.unwrap_or(Shutdown::Closing);
            if self.phase == Shutdown::Closing {
                break;
            }
        }
        if self.phase == Shutdown::Closing
            || (self.phase == Shutdown::Draining && !self.received_data)
        {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        Ok(())
    }
}

impl Connected for Connection {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.socket.connect_info()
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check_shutdown(cx)?;
        let before = buf.filled().len();
        let result = Pin::new(&mut self.socket).poll_read(cx, buf);
        self.received_data |= buf.filled().len() > before;
        result
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check_shutdown(cx)?;
        Pin::new(&mut self.socket).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.check_shutdown(cx)?;
        Pin::new(&mut self.socket).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check_shutdown(cx)?;
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check_shutdown(cx)?;
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}
