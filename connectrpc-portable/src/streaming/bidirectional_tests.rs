use core::{
    cell::Cell,
    future::{Future, pending},
    pin::pin,
    task::{Context, Poll, Waker},
};

use buffa_types::google::protobuf::StringValue;

use super::*;
use crate::streaming::{Codec, Request, ServerBuffers};
use crate::{Code, Header, Status, transport::tests::ready};

const PATH: &str = "/fixture.Duplex/Talk";
#[cfg(not(feature = "json"))]
const TALK: Method<StringValue, StringValue> = Method::new(PATH);
#[cfg(feature = "json")]
const TALK: Method<StringValue, StringValue> = Method::new(PATH).with_json();
const PROTO: &[u8] = b"\0\0\0\0\x03\x0a\x01x";
const END: &[u8] = b"\x02\0\0\0\x02{}";
const TERMINAL_ERROR: &[u8] =
    b"\x02\0\0\0\x3a{\"error\":{\"code\":\"aborted\"},\"metadata\":{\"test-end\":[\"x\"]}}";

struct Exchange<'a> {
    sent: Cell<usize>,
    finished: Cell<bool>,
    canceled: Cell<bool>,
    blocked: Cell<bool>,
    respond_after_send: bool,
    status: u16,
    media: &'static str,
    data: &'a [u8],
}

impl<'a> Exchange<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            sent: Cell::new(0),
            finished: Cell::new(false),
            canceled: Cell::new(false),
            blocked: Cell::new(false),
            respond_after_send: false,
            status: 200,
            media: Codec::Proto.stream_content_type(),
            data,
        }
    }
}

struct Write<'a>(&'a Exchange<'a>);
struct Read<'a> {
    link: &'a Exchange<'a>,
    data: &'a [u8],
}

impl ResetStream for Write<'_> {
    fn reset(&mut self) {
        self.0.canceled.set(true);
    }
}

impl ResetStream for Read<'_> {
    fn reset(&mut self) {
        self.link.canceled.set(true);
    }
}

impl ClientTransport for Exchange<'_> {
    type Error = ();
    type Send<'a>
        = Write<'a>
    where
        Self: 'a;
    type Receive<'a>
        = Read<'a>
    where
        Self: 'a;

    async fn open<'a>(
        &'a self,
        request: UploadRequest<'_>,
    ) -> Result<(Self::Send<'a>, Self::Receive<'a>), CallError<()>> {
        assert_eq!(request.path(), PATH);
        assert!(request.headers().any(|field| field.name == "content-type"));
        Ok((
            Write(self),
            Read {
                link: self,
                data: self.data,
            },
        ))
    }
}

impl BodyWrite for Write<'_> {
    type Error = ();

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<()>> {
        if self.0.canceled.get() {
            return Err(TransportError::Canceled);
        }
        if self.0.blocked.get() {
            pending::<()>().await;
        }
        let size = input.len().min(3);
        self.0.sent.set(self.0.sent.get() + size);
        Ok(size)
    }

    async fn finish(&mut self) -> Result<(), TransportError<()>> {
        self.0.finished.set(true);
        Ok(())
    }
}

impl BodyRead for Read<'_> {
    type Error = ();

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<()>> {
        if self.link.canceled.get() {
            return Err(TransportError::Canceled);
        }
        if self.link.blocked.get() {
            pending::<()>().await;
        }
        let count = self.data.len().min(output.len()).min(2);
        output[..count].copy_from_slice(&self.data[..count]);
        self.data = &self.data[count..];
        Ok(count)
    }
}

impl ResponseBody for Read<'_> {
    async fn receive_head(&mut self, head: &mut ResponseHead<'_>) -> Result<(), CallError<()>> {
        if self.link.respond_after_send && self.link.sent.get() == 0 {
            pending::<()>().await;
        }
        head.accept(
            self.link.status,
            &[
                Header::new("content-type", self.link.media.as_bytes()),
                Header::new("test-head", b"leading"),
            ],
        )?;
        Ok(())
    }
}

fn cancel_pending<F: Future>(future: F) {
    assert!(matches!(
        pin!(future).poll(&mut Context::from_waker(Waker::noop())),
        Poll::Pending
    ));
}

#[cfg(feature = "json")]
#[test]
fn missing_json_codec_fails_during_open() {
    let client = Client::new(Exchange::new(END), Limits::default());
    assert!(matches!(
        ready(client.bidirectional(
            &Method::<StringValue, StringValue>::new("/would-call-wrong-transport"),
            CallOptions {
                codec: Codec::Json,
                ..CallOptions::default()
            },
        )),
        Err(CallError::Json(crate::streaming::JsonError::Unavailable))
    ));
}

#[test]
fn half_close_keeps_receiving_and_terminal_releases_both_halves() {
    for (codec, data) in [
        (Codec::Proto, PROTO),
        #[cfg(feature = "json")]
        (Codec::Json, b"\0\0\0\0\x03\"x\""),
    ] {
        let data = [data, data, END].concat();
        let mut link = Exchange::new(&data);
        link.respond_after_send = true;
        link.media = codec.stream_content_type();
        let client = Client::new(link, Limits::default());
        let (mut tx, mut rx) = ready(client.bidirectional(
            &TALK,
            CallOptions {
                codec,
                ..CallOptions::default()
            },
        ))
        .unwrap();
        assert!(rx.headers().is_none());

        let mut send = [0; 128];
        let mut receive = [0; 128];
        let mut cache = SizeCache::new();
        let message = StringValue {
            value: "x".into(),
            ..Default::default()
        };
        let error = ready(tx.send(&message, &mut [], &mut cache)).unwrap_err();
        match codec {
            Codec::Proto => assert!(matches!(error, CallError::Encode(_))),
            #[cfg(feature = "json")]
            Codec::Json => assert!(matches!(error, CallError::Json(_))),
        }
        ready(tx.send(&message, &mut send, &mut cache)).unwrap();
        ready(rx.receive_head()).unwrap();
        assert_eq!(rx.headers().unwrap().iter().count(), 1);
        let first = ready(rx.next(&mut receive)).unwrap().unwrap();
        assert_eq!(first.view().is_some(), codec == Codec::Proto);
        assert_eq!(first.into_owned().unwrap().value, "x");
        ready(tx.send(&message, &mut send, &mut cache)).unwrap();
        ready(tx.half_close()).unwrap();
        assert!(client.transport.finished.get());
        assert_eq!(
            ready(rx.next(&mut receive))
                .unwrap()
                .unwrap()
                .into_owned()
                .unwrap()
                .value,
            "x"
        );
        assert!(ready(rx.next(&mut receive)).unwrap().is_none());
        assert!(ready(rx.next(&mut receive)).unwrap().is_none());
        assert!(rx.trailers().unwrap().iter().next().is_none());
        drop(rx);
        assert!(!client.into_transport().canceled.get());
    }
}

#[test]
fn pending_head_read_or_write_cancels_both_halves() {
    let mut link = Exchange::new(END);
    link.respond_after_send = true;
    let client = Client::new(link, Limits::default());
    let (mut tx, mut rx) = ready(client.bidirectional(&TALK, CallOptions::default())).unwrap();
    cancel_pending(rx.receive_head());
    assert!(matches!(
        ready(rx.next(&mut [0; 128])),
        Err(CallError::Envelope(EnvelopeError::Closed))
    ));
    assert!(matches!(
        ready(tx.send(
            &StringValue::default(),
            &mut [0; 128],
            &mut SizeCache::new()
        )),
        Err(CallError::Envelope(EnvelopeError::Body(
            BodyError::Transport(TransportError::Canceled)
        )))
    ));

    for write in [true, false] {
        let client = Client::new(Exchange::new(END), Limits::default());
        let (mut tx, mut rx) = ready(client.bidirectional(&TALK, CallOptions::default())).unwrap();
        ready(rx.receive_head()).unwrap();
        client.transport.blocked.set(true);
        let mut scratch = [0; 128];
        let mut cache = SizeCache::new();
        if write {
            cancel_pending(tx.send(&StringValue::default(), &mut scratch, &mut cache));
            assert!(matches!(
                ready(tx.send(&StringValue::default(), &mut scratch, &mut cache)),
                Err(CallError::Envelope(EnvelopeError::Closed))
            ));
            assert!(matches!(
                ready(rx.next(&mut scratch)),
                Err(CallError::Envelope(EnvelopeError::Body(
                    BodyError::Transport(TransportError::Canceled)
                )))
            ));
        } else {
            cancel_pending(rx.next(&mut scratch));
            assert!(matches!(
                ready(rx.next(&mut scratch)),
                Err(CallError::Envelope(EnvelopeError::Closed))
            ));
        }
        assert!(client.transport.canceled.get());
    }
}

#[test]
fn invalid_terminal_or_headers_cancel_and_remote_errors_complete() {
    let data = [END, b"extra"].concat();
    for (input, media, after_end) in [
        (data.as_slice(), Codec::Proto.stream_content_type(), true),
        (END, "wrong", false),
    ] {
        let mut link = Exchange::new(input);
        link.media = media;
        let client = Client::new(link, Limits::default());
        let (tx, mut rx) = ready(client.bidirectional(&TALK, CallOptions::default())).unwrap();
        ready(tx.half_close()).unwrap();
        let error = ready(rx.next(&mut [0; 128])).err().unwrap();
        if after_end {
            assert!(matches!(
                error,
                CallError::Envelope(EnvelopeError::AfterEnd)
            ));
        } else {
            assert!(matches!(error, CallError::Protocol(_)));
        }
        assert!(client.transport.canceled.get());
    }

    for (status, media, data, code) in [
        (
            200,
            Codec::Proto.stream_content_type(),
            TERMINAL_ERROR,
            Code::Aborted,
        ),
        (
            404,
            "application/json",
            &br#"{"code":"unimplemented"}"#[..],
            Code::Unimplemented,
        ),
    ] {
        let mut link = Exchange::new(data);
        link.status = status;
        link.media = media;
        let client = Client::new(link, Limits::default());
        let (tx, mut rx) = ready(client.bidirectional(&TALK, CallOptions::default())).unwrap();
        ready(tx.half_close()).unwrap();
        assert!(matches!(
            ready(rx.next(&mut [0; 128])),
            Err(CallError::Remote { status: Status { code: observed, .. }, http_status })
                if observed == code && http_status == status
        ));
        assert_eq!(
            rx.trailers().unwrap().iter().count(),
            usize::from(status == 200)
        );
        assert!(!client.transport.canceled.get());
    }
}

#[test]
fn dispatch_emits_terminal_for_invalid_request_or_zero_deadline() {
    use crate::streaming::{
        EndStream, RequestStream, ResponseTransport, ResponseWriter, WireResponseHead,
    };
    use crate::transport::tests::Fragmented;
    use alloc::vec::Vec;

    #[derive(Default)]
    struct Reply(Vec<u8>, bool);

    impl BodyWrite for Reply {
        type Error = ();
        async fn write(&mut self, data: &[u8]) -> Result<usize, TransportError<()>> {
            self.0.extend_from_slice(data);
            Ok(data.len())
        }
        async fn finish(&mut self) -> Result<(), TransportError<()>> {
            self.1 = true;
            Ok(())
        }
    }

    impl ResponseTransport for Reply {
        async fn start_response(
            &mut self,
            head: WireResponseHead<'_>,
        ) -> Result<(), TransportError<()>> {
            assert_eq!(head.status, 200);
            Ok(())
        }
    }

    for (timeout, code) in [
        ("0", Code::DeadlineExceeded),
        ("20", Code::ResourceExhausted),
    ] {
        let limits = Limits {
            max_request_bytes: 2,
            ..Limits::default()
        };
        let fields = [
            Header::new(
                "content-type",
                Codec::Proto.stream_content_type().as_bytes(),
            ),
            Header::new("connect-timeout-ms", timeout.as_bytes()),
        ];
        let request = Request::prepare("POST", PATH, &fields, &limits).unwrap();
        let mut incoming = Fragmented(PROTO);
        let mut outgoing = Reply::default();
        let mut receive = [0; 32];
        let mut send = [0; 128];
        let mut cache = SizeCache::new();
        ready(request.handle_bidirectional(
            &TALK,
            (&mut incoming, &mut outgoing),
            ServerBuffers {
                receive: &mut receive,
                send: &mut send,
                size_cache: &mut cache,
            },
            async |requests: &mut RequestStream<'_, StringValue, Fragmented<'_>>,
                   responses: &mut ResponseWriter<'_, StringValue, Reply>| {
                assert_eq!(timeout, "20");
                responses
                    .send(&requests.next().await?.unwrap().into_owned()?)
                    .await?;
                Ok(EndStream::default())
            },
        ))
        .unwrap();
        assert!(outgoing.1);
        assert_eq!(outgoing.0[0], 2);
        assert_eq!(
            EndStream::decode(&outgoing.0[5..], &limits)
                .unwrap()
                .error
                .unwrap()
                .code,
            code
        );
    }
}
