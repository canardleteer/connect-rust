use super::*;
use alloc::{rc::Rc, vec, vec::Vec};
use buffa::SizeCache;
use buffa_types::google::protobuf::StringValue;
use connectrpc_portable::{
    Code, Limits, Metadata, Status, Timeout,
    streaming::{
        CallError, CallOptions, Client as Rpc, ConnectionDisposition, EndStream, Method,
        ServerBuffers,
    },
};
use core::{
    cell::{Cell, RefCell},
    convert::Infallible,
    future::pending,
};
use futures::{executor::block_on, poll};

const METHOD: Method<StringValue, StringValue> = Method::new("/fixture.Duplex/Talk");
const HEAD: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: application/connect+proto\r\nTransfer-Encoding: chunked\r\nx-first: a\r\nx-first: b\r\n\r\n";
const POST: &[u8] = b"POST /fixture.Duplex/Talk HTTP/1.1\r\nContent-Type: application/connect+proto\r\nTransfer-Encoding: chunked\r\n\r\n";
const MSG: &[u8] = b"\0\0\0\0\x03\x0a\x01x";
const END: &[u8] = b"\x02\0\0\0\x02{}";

#[derive(Clone, Default)]
struct Writer {
    wire: Rc<RefCell<Vec<u8>>>,
    blocked: Rc<Cell<bool>>,
}

impl ErrorType for Writer {
    type Error = Infallible;
}
impl Write for Writer {
    async fn write(&mut self, buf: &[u8]) -> Result<usize, Infallible> {
        if self.blocked.get() {
            pending().await
        } else {
            let n = buf.len().min(3);
            self.wire.borrow_mut().extend_from_slice(&buf[..n]);
            Ok(n)
        }
    }
    async fn flush(&mut self) -> Result<(), Infallible> {
        Ok(())
    }
}

struct Fragment<'a>(&'a [u8]);
impl ErrorType for Fragment<'_> {
    type Error = Infallible;
}
impl Read for Fragment<'_> {
    async fn read(&mut self, out: &mut [u8]) -> Result<usize, Infallible> {
        let cap = out.len().min(2);
        self.0.read(&mut out[..cap]).await
    }
}

struct Clock;
impl Timer for Clock {
    type Deadline = bool;
    fn deadline(&self, timeout: Option<Timeout>) -> bool {
        timeout.is_some_and(|t| t.duration().is_zero())
    }
    async fn until<F: Future>(&self, expired: bool, work: F) -> Result<F::Output, Elapsed> {
        if expired {
            Err(Elapsed)
        } else {
            Ok(work.await)
        }
    }
}

fn chunk(body: &[u8]) -> Vec<u8> {
    [
        alloc::format!("{:x}\r\n", body.len()).as_bytes(),
        body,
        b"\r\n",
    ]
    .concat()
}

#[test]
fn upload_keeps_the_final_response_when_a_request_write_fails() {
    use connectrpc_portable::streaming::{RequestCompletion, RequestSource, UploadBuffers};
    use core::{future::poll_fn, task::Poll};
    use embedded_io_async::ErrorKind;

    struct Once(Option<StringValue>);

    impl RequestSource<StringValue> for Once {
        async fn next(&mut self) -> Result<Option<StringValue>, Status> {
            Ok(self.0.take())
        }
    }

    struct Pipe {
        head_flushed: bool,
        failed: Rc<Cell<bool>>,
    }

    impl ErrorType for Pipe {
        type Error = ErrorKind;
    }

    impl Write for Pipe {
        async fn write(&mut self, input: &[u8]) -> Result<usize, ErrorKind> {
            if self.head_flushed {
                self.failed.set(true);
                Err(ErrorKind::BrokenPipe)
            } else {
                Ok(input.len())
            }
        }

        async fn flush(&mut self) -> Result<(), ErrorKind> {
            self.head_flushed = true;
            Ok(())
        }
    }

    struct Peer<'a>(&'a [u8], Rc<Cell<bool>>);

    impl ErrorType for Peer<'_> {
        type Error = ErrorKind;
    }

    impl Read for Peer<'_> {
        async fn read(&mut self, output: &mut [u8]) -> Result<usize, ErrorKind> {
            poll_fn(|_| {
                if self.1.get() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            Ok(self.0.read(output).await.unwrap())
        }
    }

    block_on(async {
        let failed = Rc::new(Cell::new(false));
        let reply = b"HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: 28\r\n\r\n{\"code\":\"permission_denied\"}";
        let mut head = [0; 512];
        let mut client = Rpc::new(
            Client::new(
                "host",
                Peer(reply, failed.clone()),
                Pipe {
                    head_flushed: false,
                    failed: failed.clone(),
                },
                &mut head,
                Clock,
            ),
            Limits::default(),
        );
        let mut receive = [0; 64];
        let result = client
            .client_stream(
                &METHOD,
                Once(Some(StringValue {
                    value: "x".into(),
                    ..Default::default()
                })),
                CallOptions::default(),
                UploadBuffers {
                    send: &mut [0; 64],
                    receive: &mut receive,
                    size_cache: &mut SizeCache::new(),
                },
            )
            .await
            .unwrap();
        assert!(failed.get());
        assert_eq!(result.message.err().unwrap().code, Code::PermissionDenied);
        assert_eq!(result.request, RequestCompletion::PeerFinished);
        assert_eq!(result.connection, ConnectionDisposition::Retired);
    });
}

#[test]
fn server_streaming_uses_one_fixed_length_request_envelope() {
    block_on(async {
        let response = [HEAD, &chunk(MSG), &chunk(END), b"0\r\n\r\n"].concat();
        let writer = Writer::default();
        let mut headers = [0; 512];
        let mut client = Rpc::new(
            Client::new(
                "host",
                Fragment(&response),
                writer.clone(),
                &mut headers,
                Clock,
            ),
            Limits::default(),
        );
        let mut results = client
            .server_stream(
                &METHOD,
                &StringValue {
                    value: "x".into(),
                    ..Default::default()
                },
                CallOptions::default(),
                &mut [0; 64],
                &mut SizeCache::new(),
            )
            .await
            .unwrap();
        let expected = [
            b"content-length: 8\r\nconnection: close\r\n\r\n".as_slice(),
            MSG,
        ]
        .concat();
        assert!(writer.wire.borrow().ends_with(&expected));
        let mut receive = [0; 64];
        let first = results.next(&mut receive).await.unwrap().unwrap();
        assert_eq!(first.view().unwrap().value, "x");
        assert!(results.next(&mut receive).await.unwrap().is_none());
        assert!(results.trailers().is_some());
    });
}

#[cfg(feature = "unary")]
#[test]
fn unary_fixed_length_and_single_deadline() {
    use connectrpc_portable::transport::BodyError;
    use connectrpc_portable::unary::{CallError, Client as Unary, ClientBuffers, RequestError};

    struct CountClock(Cell<usize>);

    impl Timer for CountClock {
        type Deadline = usize;

        fn deadline(&self, _timeout: Option<Timeout>) -> usize {
            self.0.set(self.0.get() + 1);
            self.0.get()
        }

        async fn until<F: Future>(&self, deadline: usize, work: F) -> Result<F::Output, Elapsed> {
            assert_eq!(deadline, 1);
            Ok(work.await)
        }
    }

    block_on(async {
        let reply = b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: application/proto\r\nContent-Length: 3\r\nTrailer-X-Test: done\r\n\r\n\x0a\x01x";
        let limits = Limits::default();
        for bytes in [reply.as_slice(), &reply[..reply.len() - 1]] {
            let writer = Writer::default();
            let mut head = [0; 512];
            let mut client = Unary::new(
                Client::new(
                    "host",
                    Fragment(bytes),
                    writer.clone(),
                    &mut head,
                    CountClock(Cell::new(0)),
                ),
                limits.clone(),
            );
            let mut decoded = [0; 3];
            let result = client
                .call(
                    &METHOD,
                    &StringValue {
                        value: "x".into(),
                        ..Default::default()
                    },
                    Default::default(),
                    ClientBuffers {
                        send: &mut [0; 3],
                        receive: &mut decoded,
                        size_cache: &mut SizeCache::new(),
                    },
                )
                .await;
            if bytes.len() == reply.len() {
                let result = result.unwrap();
                assert_eq!(result.message.view().unwrap().value, "x");
                assert_eq!(
                    result.metadata.trailers.iter().next().unwrap().value,
                    b"done"
                );
            } else {
                assert!(matches!(
                    result,
                    Err(CallError::Body(BodyError::Transport(
                        TransportError::Truncated
                    )))
                ));
            }
            assert!(
                writer
                    .wire
                    .borrow()
                    .ends_with(b"content-length: 3\r\nconnection: close\r\n\r\n\x0a\x01x")
            );
        }

        let request = b"GET /fixture.Duplex/Talk HTTP/1.1\r\nContent-Type: application/proto\r\nContent-Length: 3\r\n\r\nxyz";
        let writer = Writer::default();
        let mut scratch = [0; 512];
        let output = &mut [0; 64][..];
        let limits = &limits;
        let exchange = accept_unary(
            Fragment(request),
            writer.clone(),
            &mut scratch,
            limits,
            async move |prepared, _| {
                let rejection = prepared.unwrap_err();
                assert!(matches!(rejection, RequestError::Method));
                rejection.reply(limits, output)
            },
        )
        .await
        .unwrap();
        assert!(!exchange.request_complete());
        assert!(writer.wire.borrow().starts_with(b"HTTP/1.1 405 \r\n"));
        assert!(
            writer
                .wire
                .borrow()
                .ends_with(b"content-length: 0\r\nconnection: close\r\n\r\n")
        );
        assert_eq!(
            exchange.retire(async |_| Ok(()), 1).await.unwrap(),
            ConnectionDisposition::Retired,
        );
    });
}

#[test]
fn writes_and_finishes_incrementally_then_reads_replies_and_duplicates() {
    block_on(async {
        for messages in [0, 2] {
            let mut response = [b"HTTP/1.1 103 Early Hints\r\n\r\n".as_slice(), HEAD].concat();
            for _ in 0..messages {
                response.extend(chunk(MSG));
            }
            response.extend(chunk(END));
            response.extend(b"0\r\n\r\n");
            let out = Writer::default();
            let mut head = [0; 512];
            let client = Rpc::new(
                Client::new(
                    "host:123",
                    Fragment(&response),
                    out.clone(),
                    &mut head,
                    Clock,
                ),
                Limits::default(),
            );
            let (mut send, mut read) = client
                .bidirectional(&METHOD, CallOptions::default())
                .await
                .unwrap();
            assert!(
                out.wire
                    .borrow()
                    .starts_with(b"POST /fixture.Duplex/Talk HTTP/1.1\r\n")
            );
            assert!(!out.wire.borrow().ends_with(b"0\r\n\r\n"));
            let mut scratch = [0; 64];
            for _ in 0..messages {
                send.send(
                    &StringValue {
                        value: "x".into(),
                        ..Default::default()
                    },
                    &mut scratch,
                    &mut SizeCache::new(),
                )
                .await
                .unwrap();
                assert!(out.wire.borrow().ends_with(b"3\r\n\x0a\x01x\r\n"));
            }
            send.half_close().await.unwrap();
            assert!(out.wire.borrow().ends_with(b"0\r\n\r\n"));
            for _ in 0..messages {
                assert_eq!(
                    read.next(&mut scratch)
                        .await
                        .unwrap()
                        .unwrap()
                        .into_owned()
                        .unwrap()
                        .value,
                    "x"
                );
            }
            assert!(read.next(&mut scratch).await.unwrap().is_none());
            assert_eq!(read.headers().unwrap().iter().count(), 2);
            assert!(read.trailers().is_some());
            assert!(
                client
                    .bidirectional(&METHOD, CallOptions::default())
                    .await
                    .is_err()
            );
        }
    });
}

#[test]
fn server_checks_eof_and_allows_a_late_terminal_error() {
    block_on(async {
        let mut wire_request = POST.to_vec();
        wire_request.extend(chunk(MSG));
        wire_request.extend(b"0\r\n\r\n");
        let response = Writer::default();
        let limits = Limits::default();
        let mut head = [0; 512];
        let (req, mut server) = accept(
            Fragment(&wire_request),
            response.clone(),
            &mut head,
            &limits,
        )
        .await
        .unwrap();
        let (mut r, mut w) = server.bodies();
        req.unwrap()
            .handle_bidirectional(
                &METHOD,
                (&mut r, &mut w),
                ServerBuffers {
                    receive: &mut [0; 128],
                    send: &mut [0; 128],
                    size_cache: &mut SizeCache::new(),
                },
                async |r, w| {
                    let request = r.next().await?.unwrap().into_owned()?;
                    assert!(w.send(&request).await.is_err());
                    assert!(response.wire.borrow().is_empty());
                    assert!(r.next().await?.is_none());
                    let mut fields = Metadata::default();
                    fields.append("test", "a").unwrap();
                    fields.append("test", "b").unwrap();
                    w.start(&fields).await?;
                    w.send(&request).await?;
                    Ok(EndStream {
                        error: Some(Status::new(Code::Aborted)),
                        metadata: fields,
                    })
                },
            )
            .await
            .unwrap();
        assert!(server.request_complete());
        assert_eq!(
            server.retire(async |_| Ok(()), 8).await.unwrap(),
            ConnectionDisposition::Retired
        );
        let bytes = response.wire.take();
        let mut head = [0; 512];
        let client = Rpc::new(
            Client::new(
                "host",
                Fragment(&bytes),
                Writer::default(),
                &mut head,
                Clock,
            ),
            limits,
        );
        let (tx, mut rx) = client
            .bidirectional(&METHOD, Default::default())
            .await
            .unwrap();
        tx.half_close().await.unwrap();
        assert!(rx.next(&mut [0; 128]).await.unwrap().is_some());
        assert!(
            matches!(rx.next(&mut [0; 128]).await,Err(CallError::Remote { status, .. }) if status.code == Code::Aborted)
        );
        assert_eq!(rx.trailers().unwrap().iter().count(), 2);
    });
}

#[test]
fn early_rejection_wakes_blocked_upload_and_preserves_status() {
    block_on(async {
        let mut head = [0; 512];
        let bytes = b"HTTP/1.1 403 Forbidden\r\ncontent-type: application/json\r\ncontent-length: 28\r\n\r\n{\"code\":\"permission_denied\"}";
        let out = Writer::default();
        let client = Rpc::new(
            Client::new("host", Fragment(bytes), out.clone(), &mut head, Clock),
            Limits::default(),
        );
        let (mut tx, mut rx) = client
            .bidirectional(&METHOD, Default::default())
            .await
            .unwrap();
        out.blocked.set(true);
        let write = async {
            tx.send(&Default::default(), &mut [0; 64], &mut SizeCache::new())
                .await
        };
        let mut write = core::pin::pin!(write);
        assert!(poll!(&mut write).is_pending());
        rx.receive_head().await.unwrap();
        assert!(write.await.is_err());
        assert!(
            matches!(rx.next(&mut [0;64]).await, Err(CallError::Remote { status, .. }) if status.code == Code::PermissionDenied)
        );
    });
}

#[test]
fn canceled_send_and_deadlines_interrupt_the_call() {
    block_on(async {
        let mut head = [0; 512];
        let out = Writer::default();
        let client = Rpc::new(
            Client::new("host", &[][..], out.clone(), &mut head, Clock),
            Limits::default(),
        );
        let (mut tx, mut rx) = client
            .bidirectional(&METHOD, Default::default())
            .await
            .unwrap();
        out.blocked.set(true);
        {
            let mut pending = core::pin::pin!(async {
                tx.send(&Default::default(), &mut [0; 16], &mut SizeCache::new())
                    .await
            });
            assert!(poll!(&mut pending).is_pending());
        }
        assert!(matches!(
            rx.receive_head().await,
            Err(CallError::Body(
                connectrpc_portable::transport::BodyError::Transport(TransportError::Canceled)
            ))
        ));
        for (host, timeout) in [("bad\r\nhost", None), ("host", Some("0".parse().unwrap()))] {
            let mut head = [0; 512];
            let client = Rpc::new(
                Client::new(host, &[][..], out.clone(), &mut head, Clock),
                Limits::default(),
            );
            assert!(
                client
                    .bidirectional(
                        &METHOD,
                        CallOptions {
                            timeout,
                            ..Default::default()
                        }
                    )
                    .await
                    .is_err()
            );
        }
    });
}

#[test]
fn checks_framing_and_limits_http_head_and_drain() {
    block_on(async {
        for bad in [
            "content-length: 1\r\ntransfer-encoding: chunked",
            "content-length: -2",
            "transfer-encoding: gzip",
            "content-length: xyz",
            "content-length: 1\r\ncontent-length: 1",
        ] {
            let data = alloc::format!("POST / HTTP/1.1\r\n{bad}\r\n\r\n");
            assert!(
                accept(
                    data.as_bytes(),
                    Writer::default(),
                    &mut [0; 512],
                    &Limits::default()
                )
                .await
                .is_err()
            );
        }
        let limits = Limits::default();
        assert!(
            accept(
                &b"POST / HTTP/1.0\r\n\r\n"[..],
                Writer::default(),
                &mut [0; 512],
                &limits
            )
            .await
            .is_err()
        );
        assert!(
            accept(POST, Writer::default(), &mut [0; 8], &limits)
                .await
                .is_err()
        );
        let mut head = vec![0; POST.len()];
        assert!(
            accept(POST, Writer::default(), &mut head, &limits)
                .await
                .is_err()
        );
        for (prefix, tail) in [(HEAD, chunk(END)), (&b"HTTP/1.1 200 OK\r\nContent-Type: application/connect+proto\r\nContent-Length: 8\r\n\r\n"[..], END.to_vec())] {
            let bytes = [prefix, &tail].concat();
            let mut head = [0; 512];
            let client = Rpc::new(Client::new("host", Fragment(&bytes), Writer::default(), &mut head, Clock), limits.clone());
            let (tx, mut rx) = client.bidirectional(&METHOD, Default::default()).await.unwrap();
            tx.half_close().await.unwrap();
            assert!(rx.next(&mut [0;64]).await.is_err());
        }
        let large = [POST, &vec![1; 2048]].concat();
        let mut head = [0; 512];
        let mut input = Fragment(&large);
        let (_, server) = accept(&mut input, Writer::default(), &mut head, &limits)
            .await
            .unwrap();
        assert!(!server.request_complete());
        assert_eq!(
            server.retire(async |_| Ok(()), 7).await.unwrap(),
            ConnectionDisposition::Retired
        );
        assert!(input.0.len() >= 2048 - 8);
    });
}

#[test]
fn canceling_the_receiver_releases_an_idle_socket_writer() {
    block_on(async {
        for stage in 0..3 {
            let bytes = [HEAD, &chunk(MSG), &chunk(END), b"0\r\n\r\n"].concat();
            let out = Writer::default();
            let mut head = [0; 512];
            let client = Rpc::new(
                Client::new("host", &bytes[..], out.clone(), &mut head, Clock),
                Limits::default(),
            );
            let (mut tx, mut rx) = client
                .bidirectional(&METHOD, Default::default())
                .await
                .unwrap();
            if stage == 0 {
                drop(rx);
                assert!(
                    tx.send(&Default::default(), &mut [0; 32], &mut SizeCache::new())
                        .await
                        .is_err()
                );
            } else {
                tx.half_close().await.unwrap();
                assert_eq!(Rc::strong_count(&out.wire), 2);
                if stage == 2 {
                    assert!(rx.next(&mut [0; 32]).await.unwrap().is_some());
                }
                drop(rx);
            }
            assert_eq!(Rc::strong_count(&out.wire), 1);
        }
    });
}
