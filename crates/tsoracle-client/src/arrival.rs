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

//! What arrived from a server for one request, and thus what an error status stands for.
//!
//! The status that a call returns does not show its origin. The gRPC library makes a status of its
//! own when a connection fails, when an answer ends too early, and when it cannot read an answer.
//! It uses codes for this that a server can send too. [`ObservedChannel`] therefore looks at the
//! answer below the library, and [`Arrival`] keeps what it saw.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use http_body::{Body as _, Frame, SizeHint};
use parking_lot::Mutex;
use tonic::body::Body;
use tonic::transport::Channel;
use tonic::{Code, Status};
use tower_service::Service;
use tsoracle_proto::v1::tso_service_client::TsoServiceClient;

/// The header, or the trailer, that ends each gRPC answer.
const GRPC_STATUS: &str = "grpc-status";

/// A client for one request on `channel`, and what arrives for this request.
pub(crate) fn observe(channel: Channel) -> (TsoServiceClient<ObservedChannel>, Arrival) {
    let arrival = Arrival::new();
    let observed = ObservedChannel {
        channel,
        arrival: arrival.clone(),
    };
    (TsoServiceClient::new(observed), arrival)
}

/// What an error status stands for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatusClass {
    /// The server sent it as its answer.
    Answer,
    /// No server took care of the request: no `grpc-status` arrived, or the server answered that it
    /// cannot serve now. The request possibly arrived and changed the state of the server.
    OutOfService,
    /// The library could not read what the server sent. The server possibly did the request.
    Unreadable,
}

/// What arrived for one request. The default is that nothing arrived, so a request that did not
/// come to [`ObservedChannel`] is never the answer of a server.
#[derive(Clone)]
pub(crate) struct Arrival(Arc<Mutex<Seen>>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
    /// No `grpc-status`, and nothing that can still bring one. The request did not leave the
    /// client, the connection failed, or the answer is over. The error page of an HTTP proxy is
    /// here from its first byte, because it is not a gRPC answer.
    NoStatus,
    /// The start of a gRPC answer. The library did not read it to its end.
    Open,
    /// The `grpc-status` of the server.
    Status(Code),
}

impl Arrival {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Seen::NoStatus)))
    }

    /// What `status`, the error of this request, stands for.
    ///
    /// A `grpc-status` with another code than `status` arrived when the library refused the answer
    /// for another reason, for example its compression. The code of `status` is then not from the
    /// server.
    pub(crate) fn classify(&self, status: &Status) -> StatusClass {
        match *self.0.lock() {
            Seen::NoStatus => StatusClass::OutOfService,
            Seen::Open => StatusClass::Unreadable,
            Seen::Status(code) if code != status.code() => StatusClass::Unreadable,
            Seen::Status(Code::Unavailable | Code::DeadlineExceeded) => StatusClass::OutOfService,
            Seen::Status(_) => StatusClass::Answer,
        }
    }

    fn set(&self, seen: Seen) {
        *self.0.lock() = seen;
    }

    fn headers(&self, response: &http::Response<Body>) {
        self.set(match status_in(response.headers()) {
            Some(code) => Seen::Status(code),
            // The library does not read a body that is over with the headers.
            None if response.status() == http::StatusCode::OK
                && !response.body().is_end_stream() =>
            {
                Seen::Open
            }
            None => Seen::NoStatus,
        });
    }

    fn trailers(&self, trailers: &http::HeaderMap) {
        match status_in(trailers) {
            Some(code) => self.set(Seen::Status(code)),
            None => self.end(),
        }
    }

    /// The answer is over, and no further status arrives.
    fn end(&self) {
        let mut seen = self.0.lock();
        if *seen == Seen::Open {
            *seen = Seen::NoStatus;
        }
    }
}

fn status_in(headers: &http::HeaderMap) -> Option<Code> {
    let code = headers.get(GRPC_STATUS)?;
    Some(Code::from_bytes(code.as_bytes()))
}

/// The channel of one request. It records in its [`Arrival`] what the channel below it receives. It
/// changes nothing.
pub(crate) struct ObservedChannel {
    channel: Channel,
    arrival: Arrival,
}

impl Service<http::Request<Body>> for ObservedChannel {
    type Response = http::Response<ObservedBody>;
    type Error = tonic::transport::Error;
    type Future = ObservedResponse;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> ObservedResponse {
        ObservedResponse {
            response: self.channel.call(request),
            arrival: self.arrival.clone(),
        }
    }
}

/// The response of an [`ObservedChannel`]. It is complete when the headers arrive.
pub(crate) struct ObservedResponse {
    response: <Channel as Service<http::Request<Body>>>::Future,
    arrival: Arrival,
}

impl Future for ObservedResponse {
    type Output = Result<http::Response<ObservedBody>, tonic::transport::Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let response = ready!(Pin::new(&mut self.response).poll(cx))?;
        self.arrival.headers(&response);
        let arrival = self.arrival.clone();
        Poll::Ready(Ok(response.map(|body| ObservedBody { body, arrival })))
    }
}

/// The content of a response of an [`ObservedChannel`].
pub(crate) struct ObservedBody {
    body: Body,
    arrival: Arrival,
}

impl http_body::Body for ObservedBody {
    type Data = <Body as http_body::Body>::Data;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Status>>> {
        let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
        match &frame {
            Some(Ok(frame)) => {
                if let Some(trailers) = frame.trailers_ref() {
                    self.arrival.trailers(trailers);
                }
            }
            // The answer did not come to its end, so a status in its headers proves nothing.
            Some(Err(_)) => self.arrival.set(Seen::NoStatus),
            None => self.arrival.end(),
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod classes;
