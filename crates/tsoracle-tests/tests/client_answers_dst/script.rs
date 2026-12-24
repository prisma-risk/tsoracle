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

//! An answer as its HTTP/2 frames. A test writes the parts that a gRPC library does not let it
//! write: a missing status, a refused encoding, or the page of an HTTP proxy.

use h2::server::SendResponse;
use tonic::codegen::{Bytes, http};
use tonic::{Code, Status};

use http::{HeaderMap, HeaderValue};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Content {
    /// The stream ends with the headers, if there are no trailers.
    Nothing,
    /// The message that a correct server sends for the request.
    Answer,
    Bytes(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Script {
    pub http: u16,
    pub headers: HeaderMap,
    pub content: Content,
    /// The stream ends without trailers if there are none.
    pub trailers: Option<HeaderMap>,
}

/// The header `name` with `value`.
pub fn field(name: &'static str, value: &str) -> HeaderMap {
    let value = HeaderValue::from_str(value).expect("a header value");
    HeaderMap::from_iter([(http::HeaderName::from_static(name), value)])
}

/// The headers in which a server sends `status`.
fn fields(status: Status) -> HeaderMap {
    status.into_http::<()>().into_parts().0.headers
}

impl Script {
    /// The correct answer of a server.
    pub fn answer() -> Self {
        Self {
            http: 200,
            headers: field("content-type", "application/grpc"),
            content: Content::Answer,
            trailers: Some(field("grpc-status", "0")),
        }
    }

    /// The error of a server that sends its status in the headers. The stream ends with them.
    pub fn error(status: Status) -> Self {
        Self {
            headers: fields(status),
            content: Content::Nothing,
            trailers: None,
            ..Self::answer()
        }
    }

    /// The error of a server that sends its status in the trailers.
    pub fn late_error(status: Status) -> Self {
        let mut trailers = fields(status);
        trailers.remove("content-type");
        Self {
            content: Content::Nothing,
            trailers: Some(trailers),
            ..Self::answer()
        }
    }

    /// The page of an HTTP proxy, which knows nothing of gRPC.
    pub fn page(http: u16, length: usize) -> Self {
        let text = "<html>".bytes().chain(std::iter::repeat(b' '));
        Self {
            http,
            headers: field("content-type", "text/html"),
            content: Content::Bytes(text.take(length).collect()),
            trailers: None,
        }
    }

    pub fn with_header(mut self, name: &'static str, value: &str) -> Self {
        self.headers.extend(field(name, value));
        self
    }

    pub fn with_content(self, content: Content) -> Self {
        Self { content, ..self }
    }

    pub fn with_trailers(self, trailers: Option<HeaderMap>) -> Self {
        Self { trailers, ..self }
    }

    /// Send the frames. `answer` is the message of [`Content::Answer`].
    pub fn play(self, answer: Vec<u8>, respond: &mut SendResponse<Bytes>) {
        let content = match self.content {
            Content::Nothing => None,
            Content::Answer => Some(answer),
            Content::Bytes(bytes) => Some(bytes),
        };
        let mut head = http::Response::new(());
        *head.status_mut() = http::StatusCode::from_u16(self.http).expect("an HTTP status");
        *head.headers_mut() = self.headers;
        let is_over = content.is_none() && self.trailers.is_none();
        let Ok(mut body) = respond.send_response(head, is_over) else {
            return;
        };
        if let Some(content) = content {
            let _ = body.send_data(content.into(), self.trailers.is_none());
        }
        if let Some(trailers) = self.trailers {
            let _ = body.send_trailers(trailers);
        }
    }
}

/// A status with a text, as a server sends it.
pub fn status(code: Code) -> Status {
    Status::new(code, "the server rejects the request")
}

/// Each code of an error.
pub const ERRORS: [Code; 16] = [
    Code::Cancelled,
    Code::Unknown,
    Code::InvalidArgument,
    Code::DeadlineExceeded,
    Code::NotFound,
    Code::AlreadyExists,
    Code::PermissionDenied,
    Code::ResourceExhausted,
    Code::FailedPrecondition,
    Code::Aborted,
    Code::OutOfRange,
    Code::Unimplemented,
    Code::Internal,
    Code::Unavailable,
    Code::DataLoss,
    Code::Unauthenticated,
];

/// HTTP statuses of a proxy that did not bring an answer. The library gives another code for each
/// of the first ones.
pub const PROXY_ERRORS: [u16; 15] = [
    400, 401, 403, 404, 429, 502, 503, 504, 408, 413, 431, 499, 500, 520, 302,
];
