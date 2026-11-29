use alloc::{string::String, vec::Vec};
use core::{
    cell::Cell,
    future::{Future, pending},
    pin::pin,
    task::{Context, Poll, Waker},
};

use buffa_types::google::protobuf::StringValue;

use super::*;
use crate::{Code, Header, Metadata, transport::TransportError, transport::tests::ready};

const PATH: &str = "/fixture.Stream/Watch";
#[cfg(not(feature = "json"))]
const WATCH: Method<StringValue, StringValue> = Method::new(PATH);
#[cfg(feature = "json")]
const WATCH: Method<StringValue, StringValue> = Method::new(PATH).with_json();
const REQUEST: &[u8] = b"\0\0\0\0\x03\x0a\x01x";

#[derive(Default)]
struct Io<'a> {
    input: &'a [u8],
    output: Vec<u8>,
    media: Option<String>,
    status: Option<u16>,
    request_complete: Option<bool>,
    flushed: usize,
    finished: bool,
}

impl BodyRead for Io<'_> {
    type Error = ();

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<()>> {
        let size = self.input.len().min(output.len()).min(3);
        output[..size].copy_from_slice(&self.input[..size]);
        self.input = &self.input[size..];
        Ok(size)
    }
}

impl BodyWrite for Io<'_> {
    type Error = ();

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<()>> {
        let size = input.len().min(3);
        self.output.extend_from_slice(&input[..size]);
        Ok(size)
    }

    async fn flush(&mut self) -> Result<(), TransportError<()>> {
        self.flushed += 1;
        Ok(())
    }

    async fn finish(&mut self) -> Result<(), TransportError<()>> {
        self.finished = true;
        Ok(())
    }
}

impl ServerTransport for Io<'_> {
    async fn start(&mut self, head: WireResponseHead<'_>) -> Result<(), TransportError<()>> {
        assert_eq!(self.status.replace(head.status), None);
        self.request_complete = Some(head.request_complete);
        self.media = head
            .headers()
            .find(|field| field.name == "content-type")
            .map(|field| String::from_utf8(field.value.into()).unwrap());
        Ok(())
    }
}

fn code_header(codec: Codec) -> Header<'static> {
    Header::new("content-type", codec.stream_content_type().as_bytes())
}

#[test]
fn server_flushes_typed_messages_then_writes_terminal_metadata() {
    let limits = Limits::default();
    let cases = [
        (Codec::Proto, REQUEST),
        #[cfg(feature = "json")]
        (Codec::Json, b"\0\0\0\0\x03\"x\""),
    ];
    for (codec, input) in cases {
        let fields = [code_header(codec), Header::new("x-in", b"yes")];
        let request = Request::prepare("POST", PATH, &fields, &limits).unwrap();
        assert_eq!(request.path(), PATH);
        assert_eq!(request.codec(), codec);
        assert_eq!(request.metadata().iter().count(), 1);
        let calls = Cell::new(0);
        let mut adapter = Io {
            input,
            ..Io::default()
        };
        let mut send = [0; 128];
        ready(request.handle(
            &WATCH,
            &mut adapter,
            ServerBuffers {
                receive: &mut [0; 32],
                send: &mut send,
                size_cache: &mut SizeCache::new(),
            },
            async |incoming, tx| {
                assert_eq!(incoming.view().is_some(), codec == Codec::Proto);
                let message = incoming.into_owned().unwrap();
                assert_eq!(message.value, "x");
                calls.set(calls.get() + 1);
                tx.start(&Metadata::default()).await?;
                assert!(matches!(
                    tx.start(&Metadata::default()).await,
                    Err(CallError::Protocol(ProtocolError::ResponseState))
                ));
                tx.send(&message).await?;
                tx.send(&message).await?;
                let mut end = EndStream::default();
                end.metadata.append("x-end", "yes").unwrap();
                end.error = Some(Status::new(Code::Unavailable));
                Ok(end)
            },
        ))
        .unwrap();
        assert_eq!(calls.get(), 1);
        assert_eq!(adapter.status, Some(200));
        assert_eq!(adapter.media.as_deref(), Some(codec.stream_content_type()));
        assert!(adapter.finished);
        assert_eq!(adapter.flushed, 2);
        assert!(adapter.output.starts_with(&[input, input].concat()));
        let mut rx = Io {
            input: &adapter.output,
            ..Io::default()
        };
        let mut reader = EnvelopeReader::new(Direction::Response);
        for _ in 0..2 {
            assert!(matches!(
                ready(reader.next(&mut rx, &mut send, &limits)),
                Ok(Some(Frame::Message(_)))
            ));
        }
        let Some(Frame::End(end)) = ready(reader.next(&mut rx, &mut send, &limits)).unwrap() else {
            panic!("expected terminal JSON")
        };
        assert_eq!(end.error.unwrap().code, Code::Unavailable);
        assert_eq!(
            end.metadata.iter().next(),
            Some(Header::new("x-end", b"yes"))
        );
    }
}

#[test]
fn server_rejects_bad_heads_and_single_message_violations() {
    let limits = Limits {
        max_request_bytes: 3,
        ..Limits::default()
    };
    for (verb, path, headers, expected) in [
        (
            "GET",
            PATH,
            [code_header(Codec::Proto), Header::new("x", b"x")],
            405,
        ),
        (
            "POST",
            PATH,
            [
                Header::new("content-type", b"application/proto"),
                Header::new("x", b"x"),
            ],
            415,
        ),
        (
            "POST",
            PATH,
            [
                code_header(Codec::Proto),
                Header::new("connect-content-encoding", b"gzip"),
            ],
            501,
        ),
        (
            "POST",
            "bad",
            [code_header(Codec::Proto), Header::new("x", b"x")],
            400,
        ),
    ] {
        let Err(error) = Request::prepare(verb, path, &headers, &limits) else {
            panic!("expected preflight rejection")
        };
        let mut adapter = Io::default();
        ready(error.respond(&mut adapter, &limits)).unwrap();
        assert_eq!(adapter.status, Some(expected));
        assert_eq!(
            adapter.output.is_empty(),
            expected == 405 || expected == 415
        );
    }
    let mut adapter = Io::default();
    ready(RequestError::Procedure.respond(&mut adapter, &limits)).unwrap();
    assert_eq!(adapter.status, Some(404));

    for (input, timeout, expected) in [
        (REQUEST, "0", Code::DeadlineExceeded),
        (b"".as_slice(), "1", Code::Unimplemented),
        (b"\0\0\0\0\x04".as_slice(), "1", Code::ResourceExhausted),
        (b"\0\0\0\0\0\0".as_slice(), "1", Code::Unimplemented),
        (b"\x01\0\0\0\0".as_slice(), "1", Code::Internal),
        (b"\0\0\0\0\x01\xff".as_slice(), "1", Code::InvalidArgument),
    ] {
        let fields = [
            code_header(Codec::Proto),
            Header::new("connect-timeout-ms", timeout.as_bytes()),
        ];
        let request = Request::prepare("POST", PATH, &fields, &limits).unwrap();
        assert!(request.timeout().is_some());
        let mut adapter = Io {
            input,
            ..Io::default()
        };
        let mut scratch = [0; 128];
        ready(request.handle(
            &WATCH,
            &mut adapter,
            ServerBuffers {
                receive: &mut [0; 8],
                send: &mut scratch,
                size_cache: &mut SizeCache::new(),
            },
            async |_, _| panic!("rejected request reached its handler"),
        ))
        .unwrap();
        let end = EndStream::decode(&adapter.output[5..], &limits).unwrap();
        assert_eq!(end.error.unwrap().code, expected);
        assert_eq!(adapter.status, Some(200));
    }
}

struct Peer<'a> {
    status: u16,
    headers: &'a [Header<'a>],
    bytes: &'a [u8],
    request: Vec<u8>,
}

impl ClientTransport for Peer<'_> {
    type Error = ();
    type Body<'a>
        = Io<'a>
    where
        Self: 'a;

    async fn exchange<'a>(
        &'a mut self,
        request: WireRequest<'_>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<()>> {
        assert_eq!(request.path, PATH);
        let mut writer = Io::default();
        request.send(&mut writer).await?;
        assert_eq!(request.body_len(), writer.output.len() as u64);
        assert!(writer.finished);
        self.request = writer.output;
        head.accept(self.status, self.headers)?;
        Ok(Io {
            input: self.bytes,
            ..Io::default()
        })
    }
}

#[test]
fn client_lends_each_item_and_exposes_the_terminal_result() {
    let headers = [code_header(Codec::Proto), Header::new("x-start", b"yes")];
    let fixture = br#"{"metadata":{"x-end":["yes"]}}"#;
    let limits = Limits::default();
    let mut wire = Io::default();
    let mut sender = EnvelopeWriter::new(Direction::Response);
    ready(sender.message(&mut wire, &REQUEST[5..], &limits)).unwrap();
    let terminal = EndStream::decode(fixture, &limits).unwrap();
    ready(sender.finish_response(&mut wire, &terminal, &mut [0; 128], &limits)).unwrap();
    let mut client = Client::new(
        Peer {
            status: 200,
            headers: &headers,
            bytes: &wire.output,
            request: Vec::new(),
        },
        limits,
    );
    let mut rx = [0; 128];
    let start = ready(client.server_stream(
        &WATCH,
        &StringValue {
            value: "x".into(),
            ..Default::default()
        },
        CallOptions::default(),
        &mut [0; 32],
        &mut SizeCache::new(),
    ));
    let mut stream = start.unwrap();
    assert_eq!(
        stream.headers().iter().next(),
        Some(Header::new("x-start", b"yes"))
    );
    let view = ready(stream.next(&mut rx)).unwrap().unwrap();
    assert_eq!(view.view().unwrap().value, "x");
    drop(view);
    assert!(ready(stream.next(&mut rx)).unwrap().is_none());
    assert!(ready(stream.next(&mut rx)).unwrap().is_none());
    assert_eq!(stream.trailers(), Some(&terminal.metadata));
    assert!(stream.into_body().input.is_empty());
    assert_eq!(client.into_transport().request, REQUEST);
}

#[test]
fn client_reports_http_and_streaming_errors() {
    let limits = Limits::default();
    for (status, media, body, expected) in [
        (
            400,
            "application/json",
            br#"{"message":"oops"}"#.as_slice(),
            Code::Internal,
        ),
        (404, "text/plain", b"gone".as_slice(), Code::Unimplemented),
        (
            200,
            "application/connect+proto",
            b"\x02\0\0\0\x20{\"error\":{\"code\":\"unavailable\"}}".as_slice(),
            Code::Unavailable,
        ),
    ] {
        let fields = [Header::new("content-type", media.as_bytes())];
        let mut client = Client::new(
            Peer {
                status,
                headers: &fields,
                bytes: body,
                request: Vec::new(),
            },
            limits.clone(),
        );
        let mut stream = ready(client.server_stream(
            &WATCH,
            &StringValue::default(),
            CallOptions::default(),
            &mut [],
            &mut SizeCache::new(),
        ))
        .unwrap();
        let mut buffer = [0; 128];
        let Err(CallError::Remote {
            status: result,
            http_status,
        }) = ready(stream.next(&mut buffer))
        else {
            panic!("expected remote error")
        };
        assert_eq!(result.code, expected);
        assert_eq!(http_status, status);
        assert!(matches!(
            ready(stream.next(&mut buffer)),
            Err(CallError::Envelope(EnvelopeError::Closed))
        ));
    }
}

#[test]
fn upload_handler_lends_requests_and_marks_early_replies() {
    let limits = Limits::default();
    let fields = [code_header(Codec::Proto)];
    let inbound = [REQUEST, REQUEST].concat();
    for early in [false, true] {
        let request = Request::prepare("POST", PATH, &fields, &limits).unwrap();
        let mut io = Io {
            input: &inbound,
            ..Io::default()
        };
        let received = Cell::new(0);
        ready(request.handle_client_stream(
            &WATCH,
            &mut io,
            ServerBuffers {
                receive: &mut [0; 16],
                send: &mut [0; 128],
                size_cache: &mut SizeCache::new(),
            },
            async |stream| {
                while let Some(message) = stream.next().await? {
                    assert_eq!(message.view().unwrap().value, "x");
                    received.set(received.get() + 1);
                    if early {
                        break;
                    }
                }
                assert_eq!(stream.is_half_closed(), !early);
                let mut reply = Response::ok(StringValue {
                    value: "x".into(),
                    ..Default::default()
                });
                reply.metadata.trailers.append("x-end", "yes").unwrap();
                Ok(reply)
            },
        ))
        .unwrap();
        assert_eq!(io.request_complete, Some(!early));
        assert_eq!(received.get(), if early { 1 } else { 2 });
        assert_eq!(io.input, if early { REQUEST } else { b"" });
        assert!(io.finished && io.output.starts_with(REQUEST));
        let end = EndStream::decode(&io.output[REQUEST.len() + HEADER_SIZE..], &limits).unwrap();
        assert_eq!(
            end.metadata.iter().next(),
            Some(Header::new("x-end", b"yes"))
        );
    }
}

struct BlockedWrite<'a>(&'a Cell<bool>);

impl BodyWrite for BlockedWrite<'_> {
    type Error = ();

    async fn write(&mut self, _: &[u8]) -> Result<usize, TransportError<()>> {
        self.0.set(true);
        pending().await
    }

    async fn finish(&mut self) -> Result<(), TransportError<()>> {
        panic!("early response must stop the request without finishing the body");
    }
}

struct Upload<'a> {
    response: &'a [u8],
    blocked: Option<&'a Cell<bool>>,
    sent: Vec<u8>,
}

impl UploadResponse for Io<'_> {
    async fn complete(
        self,
        request: RequestCompletion,
    ) -> Result<ConnectionDisposition, TransportError<()>> {
        assert!(self.input.is_empty());
        Ok(match request {
            RequestCompletion::HalfClosed => ConnectionDisposition::Reusable,
            RequestCompletion::PeerFinished => ConnectionDisposition::Retired,
        })
    }
}

impl ClientStreamTransport for Upload<'_> {
    type Error = ();
    type Body<'a>
        = Io<'a>
    where
        Self: 'a;

    async fn upload<'a>(
        &'a mut self,
        request: UploadRequest<'_>,
        source: &mut impl RequestBody<()>,
        head: &mut ResponseHead<'_>,
    ) -> Result<Self::Body<'a>, CallError<()>> {
        assert_eq!(request.path(), PATH);
        assert_eq!(request.headers().next(), Some(code_header(Codec::Proto)));
        assert!(request.timeout().is_none());
        if let Some(blocked) = self.blocked {
            let mut writer = BlockedWrite(blocked);
            let mut send = pin!(source.send(&mut writer));
            assert!(matches!(
                send.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Pending
            ));
        } else {
            let mut writer = Io::default();
            source.send(&mut writer).await?;
            assert!(writer.finished);
            self.sent = writer.output;
        }
        head.accept(200, &[code_header(Codec::Proto)])?;
        Ok(Io {
            input: self.response,
            ..Io::default()
        })
    }
}

struct Source<'a> {
    remaining: usize,
    failed: bool,
    dropped: &'a Cell<bool>,
}

impl RequestSource<StringValue> for Source<'_> {
    async fn next(&mut self) -> Result<Option<StringValue>, Status> {
        if self.failed {
            return Err(Status::new(Code::Canceled));
        }
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        Ok(Some(StringValue {
            value: "x".into(),
            ..Default::default()
        }))
    }
}

impl Drop for Source<'_> {
    fn drop(&mut self) {
        self.dropped.set(true);
    }
}

#[test]
fn upload_distinguishes_half_close_and_a_dropped_pending_send() {
    let response = [REQUEST, b"\x02\0\0\0\x02{}"].concat();
    let mut scratch = [0; 128];
    for early in [false, true] {
        let mut receive = [0; 128];
        let blocked = Cell::new(false);
        let dropped = Cell::new(false);
        let mut client = Client::new(
            Upload {
                response: &response,
                blocked: early.then_some(&blocked),
                sent: Vec::new(),
            },
            Limits::default(),
        );
        let result = ready(client.client_stream(
            &WATCH,
            Source {
                remaining: 2,
                failed: false,
                dropped: &dropped,
            },
            CallOptions::default(),
            UploadBuffers {
                send: &mut scratch,
                receive: &mut receive,
                size_cache: &mut SizeCache::new(),
            },
        ));
        let reply = result.unwrap();
        assert_eq!(reply.message.unwrap().view().unwrap().value, "x");
        assert_eq!(reply.http_status, 200);
        assert_eq!(
            reply.request,
            if early {
                RequestCompletion::PeerFinished
            } else {
                RequestCompletion::HalfClosed
            }
        );
        assert_eq!(
            reply.connection,
            if early {
                ConnectionDisposition::Retired
            } else {
                ConnectionDisposition::Reusable
            }
        );
        assert_eq!(blocked.get(), early);
        assert!(dropped.get());
        assert_eq!(
            client.into_transport().sent,
            if early {
                Vec::new()
            } else {
                [REQUEST, REQUEST].concat()
            }
        );
    }
}

#[test]
fn upload_rejects_extra_or_missing_messages_and_preserves_remote_status() {
    let terminal = b"\x02\0\0\0\x02{}";
    let failure = b"\x02\0\0\0\x20{\"error\":{\"code\":\"unavailable\"}}";
    for (wire, expected) in [
        ([REQUEST, REQUEST, terminal].concat(), None),
        (terminal.to_vec(), None),
        (REQUEST.to_vec(), None),
        (failure.to_vec(), Some(Code::Unavailable)),
        ([REQUEST, failure].concat(), Some(Code::Unavailable)),
    ] {
        let dropped = Cell::new(false);
        let mut client = Client::new(
            Upload {
                response: &wire,
                blocked: None,
                sent: Vec::new(),
            },
            Limits::default(),
        );
        let mut receive = [0; 128];
        let result = ready(client.client_stream(
            &WATCH,
            Source {
                remaining: 0,
                failed: false,
                dropped: &dropped,
            },
            CallOptions::default(),
            UploadBuffers {
                send: &mut [0; 128],
                receive: &mut receive,
                size_cache: &mut SizeCache::new(),
            },
        ));
        match expected {
            None if wire == REQUEST => assert!(matches!(
                result,
                Err(CallError::Envelope(EnvelopeError::MissingEnd))
            )),
            None => assert!(matches!(result, Err(CallError::ResponseCount))),
            Some(code) => assert_eq!(result.unwrap().message.err().unwrap().code, code),
        }
        assert!(dropped.get());
    }
    let dropped = Cell::new(false);
    let mut client = Client::new(
        Upload {
            response: terminal,
            blocked: None,
            sent: Vec::new(),
        },
        Limits::default(),
    );
    assert!(matches!(
        ready(client.client_stream(
            &WATCH,
            Source {
                remaining: 0,
                failed: true,
                dropped: &dropped
            },
            CallOptions::default(),
            UploadBuffers {
                send: &mut [],
                receive: &mut [],
                size_cache: &mut SizeCache::new()
            },
        )),
        Err(CallError::Source(Status {
            code: Code::Canceled,
            ..
        }))
    ));
    assert!(dropped.get());
}
