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

//! The class of an error for each order in which the parts of an answer can arrive.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use http_body::{Body as _, Frame, SizeHint};
use tonic::body::Body;
use tonic::codegen::Bytes;
use tonic::{Code, Status};

use super::{Arrival, ObservedBody, StatusClass};

const CODES: [Code; 17] = [
    Code::Ok,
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

/// What arrives after the headers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    Data,
    Trailers(Option<Code>),
    Fails,
}

/// A body with these parts. Its end is known only when a reader comes to it.
struct Parts(VecDeque<Part>);

impl http_body::Body for Parts {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        Poll::Ready(self.0.pop_front().map(|part| match part {
            Part::Data => Ok(Frame::data(Bytes::from_static(b"data"))),
            Part::Trailers(code) => Ok(Frame::trailers(fields(code))),
            Part::Fails => Err(Status::internal("the stream is reset")),
        }))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(7)
    }
}

fn fields(code: Option<Code>) -> http::HeaderMap {
    let mut fields = http::HeaderMap::new();
    if let Some(code) = code {
        fields.insert("grpc-status", (code as i32).into());
    }
    fields
}

/// The answer with the HTTP status `http`, the `grpc-status` in its headers, and these parts.
/// `read` is the number of the parts that the library reads. One more is the end.
fn arrival(http: u16, head: Option<Code>, parts: &[Part], read: usize) -> Arrival {
    let arrival = Arrival::new();
    let body = Body::new(Parts(parts.iter().copied().collect()));
    let mut response = http::Response::new(body);
    *response.status_mut() = http::StatusCode::from_u16(http).unwrap();
    *response.headers_mut() = fields(head);
    arrival.headers(&response);
    let mut body = ObservedBody {
        body: response.into_body(),
        arrival: arrival.clone(),
    };
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..read {
        assert!(Pin::new(&mut body).poll_frame(&mut context).is_ready());
    }
    arrival
}

/// The class of each code when `seen` is the last `grpc-status` that arrived.
fn assert_word_of_the_server(arrival: &Arrival, seen: Code, case: &str) {
    for code in CODES {
        let expected = match code {
            code if code != seen => StatusClass::Unreadable,
            Code::Unavailable | Code::DeadlineExceeded => StatusClass::OutOfService,
            _ => StatusClass::Answer,
        };
        let class = arrival.classify(&Status::new(code, ""));
        assert_eq!(class, expected, "{case}, {seen:?} arrived, {code:?}");
    }
}

fn assert_each_code(arrival: &Arrival, expected: StatusClass, case: &str) {
    for code in CODES {
        let class = arrival.classify(&Status::new(code, ""));
        assert_eq!(class, expected, "{case}, {code:?}");
    }
}

#[test]
fn nothing_is_the_answer_of_a_server_before_the_headers() {
    assert_each_code(&Arrival::new(), StatusClass::OutOfService, "no headers");
}

#[test]
fn status_in_the_headers_is_the_word_of_the_server() {
    for http in [200, 403, 503] {
        for seen in CODES {
            for (parts, read) in [
                (&[][..], 0),
                (&[], 1),
                (&[Part::Data], 2),
                (&[Part::Trailers(None)], 1),
            ] {
                let arrival = arrival(http, Some(seen), parts, read);
                let case = format!("{http}, {parts:?}, {read} read");
                assert_word_of_the_server(&arrival, seen, &case);
            }
        }
    }
}

/// Until the trailers arrive, the answer is open. A regular HTTP answer does not count as one.
#[test]
fn status_in_the_trailers_is_the_word_of_the_server() {
    for (http, before) in [
        (200, StatusClass::Unreadable),
        (403, StatusClass::OutOfService),
        (503, StatusClass::OutOfService),
    ] {
        for seen in CODES {
            let parts = [Part::Data, Part::Trailers(Some(seen))];
            for read in [0, 1] {
                let arrival = arrival(http, None, &parts, read);
                assert_each_code(&arrival, before, &format!("{http}, {read} read"));
            }
            for read in [2, 3] {
                let arrival = arrival(http, None, &parts, read);
                assert_word_of_the_server(&arrival, seen, &format!("{http}, {read} read"));
            }
        }
    }
}

#[test]
fn answer_that_ends_without_a_status_is_out_of_service() {
    let ends: [&[Part]; 6] = [
        &[],
        &[Part::Data],
        &[Part::Trailers(None)],
        &[Part::Data, Part::Trailers(None)],
        &[Part::Fails],
        &[Part::Data, Part::Fails],
    ];
    for http in [200, 204, 403, 404, 503] {
        for parts in ends {
            // The library reads nothing after trailers or an error, so the end is known with them.
            let is_seen = matches!(parts.last(), Some(Part::Trailers(_) | Part::Fails));
            let reads = if is_seen {
                parts.len()
            } else {
                parts.len() + 1
            };
            for read in [reads, parts.len() + 1] {
                let arrival = arrival(http, None, parts, read);
                let case = format!("{http}, {parts:?}, {read} read");
                assert_each_code(&arrival, StatusClass::OutOfService, &case);
            }
        }
    }
}

/// The stream failed, so the headers do not show how the request ended.
#[test]
fn failed_stream_cancels_the_status_in_the_headers() {
    for seen in CODES {
        for parts in [&[Part::Fails][..], &[Part::Data, Part::Fails]] {
            let arrival = arrival(200, Some(seen), parts, parts.len());
            let case = format!("{seen:?}, {parts:?}");
            assert_each_code(&arrival, StatusClass::OutOfService, &case);
        }
    }
}

/// The library does not read a body that ends with the headers, so no further event tells the end.
#[test]
fn headers_that_end_the_answer_without_a_status_are_out_of_service() {
    let arrival = Arrival::new();
    arrival.headers(&http::Response::new(Body::empty()));
    assert_each_code(&arrival, StatusClass::OutOfService, "an empty answer");
}

/// A status that is no number is `Unknown` for the library too.
#[test]
fn damaged_status_is_unknown() {
    let arrival = Arrival::new();
    let mut response = http::Response::new(Body::empty());
    let value = http::HeaderValue::from_static("eight");
    response.headers_mut().insert("grpc-status", value);
    arrival.headers(&response);
    assert_word_of_the_server(&arrival, Code::Unknown, "a damaged status");
}

#[test]
fn observed_body_changes_nothing() {
    let parts = [Part::Data, Part::Data, Part::Trailers(Some(Code::Aborted))];
    let mut body = ObservedBody {
        body: Body::new(Parts(parts.into())),
        arrival: Arrival::new(),
    };
    assert!(!body.is_end_stream());
    assert_eq!(body.size_hint().exact(), Some(7));
    let mut context = Context::from_waker(Waker::noop());
    let mut next = || match Pin::new(&mut body).poll_frame(&mut context) {
        Poll::Ready(frame) => frame.map(|frame| frame.expect("a frame")),
        Poll::Pending => panic!("the frame is ready"),
    };
    for _ in 0..2 {
        let data = next().and_then(|frame| frame.into_data().ok());
        assert_eq!(data.as_deref(), Some(&b"data"[..]));
    }
    let trailers = next().and_then(|frame| frame.into_trailers().ok());
    assert_eq!(trailers, Some(fields(Some(Code::Aborted))));
    assert!(next().is_none());
    let empty = ObservedBody {
        body: Body::empty(),
        arrival: Arrival::new(),
    };
    assert!(empty.is_end_stream());
}
