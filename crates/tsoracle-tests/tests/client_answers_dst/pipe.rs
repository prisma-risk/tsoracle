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

//! A connection whose bytes from the server stop at an exact place. A test can thus cut an answer
//! at each byte, also in the middle of a frame.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// What happens with the bytes after a cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rest {
    /// The connection closes instead.
    Closes,
    /// They do not arrive, and the connection stays open.
    IsLost,
}

/// The place of the cut of one connection. A connection without a cut has no limit.
#[derive(Clone)]
pub struct Valve {
    cut: Arc<Mutex<Option<(usize, Rest)>>>,
    /// The bytes that the server wrote after the start of a cut, also the ones that do not arrive.
    offered: Arc<AtomicUsize>,
}

impl Valve {
    pub fn new(offered: &Arc<AtomicUsize>) -> Self {
        Self {
            cut: Arc::default(),
            offered: Arc::clone(offered),
        }
    }

    /// Let only the next `after` bytes of the server arrive.
    pub fn cut(&self, after: usize, rest: Rest) {
        self.offered.store(0, Ordering::SeqCst);
        *self.cut.lock().unwrap() = Some((after, rest));
    }
}

/// The connection of a server with its [`Valve`].
pub struct Pipe<S> {
    pub socket: S,
    pub valve: Valve,
}

impl<S: AsyncRead + Unpin> AsyncRead for Pipe<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buffer)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Pipe<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let Self { socket, valve } = self.get_mut();
        let mut cut = valve.cut.lock().unwrap();
        let Some((left, rest)) = &mut *cut else {
            return Pin::new(socket).poll_write(cx, bytes);
        };
        let written = match (*left, *rest) {
            (0, Rest::Closes) => {
                valve.offered.fetch_add(bytes.len(), Ordering::SeqCst);
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            (0, Rest::IsLost) => bytes.len(),
            (left, _) => {
                let part = &bytes[..bytes.len().min(left)];
                ready!(Pin::new(socket).poll_write(cx, part))?
            }
        };
        *left = left.saturating_sub(written);
        valve.offered.fetch_add(written, Ordering::SeqCst);
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}
