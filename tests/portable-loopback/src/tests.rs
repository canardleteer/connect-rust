use std::{
    future::Future,
    io,
    net::Ipv4Addr,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use buffa::SizeCache;
use connectrpc_portable::{
    Elapsed, Limits, Timeout, Timer,
    connection::{Authority, Connected},
    unary::{self, CallOptions, ClientBuffers, ClientTransport, Codec, Decoded, Request, Response},
};
use connectrpc_portable_http2::{Dial, Driver, Socket};
use embedded_io_async::{ErrorType, Read, Write};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
    task::{LocalSet, spawn_local},
    time::{Instant, timeout, timeout_at},
};

include!(concat!(env!("OUT_DIR"), "/proto.rs"));

use loopback::{Echo, EchoClient, EchoServer, Payload};

const WATCHDOG: Duration = Duration::from_secs(10);

struct Clock;

impl Timer for Clock {
    type Deadline = Instant;

    fn deadline(&self, timeout: Option<Timeout>) -> Instant {
        Instant::now() + timeout.map_or(WATCHDOG, Timeout::duration)
    }

    async fn until<F: Future>(&self, deadline: Instant, work: F) -> Result<F::Output, Elapsed> {
        timeout_at(deadline, work).await.map_err(|_| Elapsed)
    }
}

struct Io<T>(T);

impl<T> ErrorType for Io<T> {
    type Error = io::Error;
}

impl<T: AsyncRead + Unpin> Read for Io<T> {
    async fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        self.0.read(output).await
    }
}

impl<T: AsyncWrite + Unpin> Write for Io<T> {
    async fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes).await
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.0.flush().await
    }
}

impl Socket for Io<TcpStream> {
    type Error = io::Error;

    fn poll_read(&mut self, cx: &mut Context<'_>, output: &mut [u8]) -> Poll<io::Result<usize>> {
        let mut buffer = ReadBuf::new(output);
        std::task::ready!(Pin::new(&mut self.0).poll_read(cx, &mut buffer))?;
        Poll::Ready(Ok(buffer.filled().len()))
    }

    fn poll_write(&mut self, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, bytes)
    }
}

struct Handler(Codec);

impl Echo for Handler {
    async fn round_trip(
        &self,
        request: &Request<'_>,
        message: Decoded<'_, Payload>,
    ) -> Response<Payload> {
        assert_eq!(request.codec(), self.0);
        assert_eq!(message.view().is_some(), self.0 == Codec::Proto);
        let mut reply = message.into_owned().unwrap();
        reply.counter += 1;
        Response::ok(reply)
    }
}

async fn round_trip(transport: impl ClientTransport<Error: std::fmt::Debug>, codec: Codec) {
    let mut client = EchoClient(unary::Client::new(transport, Limits::default()));
    let sent = Payload {
        text: "loopback \u{2603} \"quoted\"".into(),
        counter: 9_007_199_254_740_993,
        ..Default::default()
    };
    let reply = client
        .round_trip(
            &sent,
            CallOptions {
                codec,
                ..Default::default()
            },
            ClientBuffers {
                receive: &mut [0; 256],
                send: &mut [0; 256],
                size_cache: &mut SizeCache::new(),
            },
        )
        .await
        .unwrap()
        .message
        .into_owned()
        .unwrap();
    assert_eq!(reply.text, sent.text);
    assert_eq!(reply.counter, sent.counter + 1);
}

async fn serve_http1(
    socket: TcpStream,
    codec: Codec,
    shutdown: impl AsyncFnOnce(&mut Io<tokio::net::tcp::OwnedWriteHalf>) -> io::Result<()>,
) {
    let (read, write) = socket.into_split();
    let mut send = [0; 256];
    let mut head = [0; 2048];
    let exchange = connectrpc_portable_http1::accept_unary(
        Io(read),
        Io(write),
        &mut head,
        &Limits::default(),
        async |request, input| {
            let request = request.unwrap();
            let mut receive = [0; 256];
            let body = request.read(input, &mut receive).await.unwrap();
            EchoServer(Handler(codec))
                .dispatch(&request, body, &mut send, &mut SizeCache::new())
                .await
        },
    )
    .await
    .unwrap();
    assert!(exchange.request_complete());

    exchange.retire(shutdown, 128).await.unwrap();
}

async fn http1(codec: Codec) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        serve_http1(socket, codec, async |writer| writer.0.shutdown().await).await;
    };
    let client = async {
        let (read, write) = TcpStream::connect(address).await.unwrap().into_split();
        round_trip(
            connectrpc_portable_http1::Client::new(
                &address.to_string(),
                Io(read),
                Io(write),
                &mut [0; 2048],
                Clock,
            ),
            codec,
        )
        .await;
    };
    tokio::join!(server, client);
}

#[tokio::test]
async fn second_call_completes_while_first_connection_retires() {
    timeout(WATCHDOG, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let authority = address.to_string();
        let (started, retiring) = tokio::sync::oneshot::channel();
        let (release, second_done) = tokio::sync::oneshot::channel();
        let server = async {
            let (first, _) = listener.accept().await.unwrap();
            let first_worker = serve_http1(first, Codec::Proto, async |writer| {
                writer.0.shutdown().await?;
                started.send(()).unwrap();
                second_done.await.unwrap();
                Ok(())
            });
            let second_worker = async {
                let (second, _) = listener.accept().await.unwrap();
                serve_http1(second, Codec::Proto, async |writer| {
                    writer.0.shutdown().await
                })
                .await;
            };
            tokio::join!(first_worker, second_worker);
        };
        let client = async {
            let call = || async {
                let (read, write) = TcpStream::connect(address).await.unwrap().into_split();
                round_trip(
                    connectrpc_portable_http1::Client::new(
                        &authority,
                        Io(read),
                        Io(write),
                        &mut [0; 2048],
                        Clock,
                    ),
                    Codec::Proto,
                )
                .await;
            };
            call().await;
            retiring.await.unwrap();
            call().await;
            release.send(()).unwrap();
        };
        tokio::join!(server, client);
    })
    .await
    .unwrap();
}

async fn http2(codec: Codec) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let authority = address.to_string();
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        let (endpoint, driver) = Driver::server(Io(socket));
        let driving = spawn_local(driver.run());
        let mut send = [0; 256];
        endpoint
            .accept_unary()
            .await
            .unwrap()
            .dispatch(&Limits::default(), async |request, input| {
                let request = request.unwrap();
                let mut receive = [0; 256];
                let body = request.read(input, &mut receive).await.unwrap();
                EchoServer(Handler(codec))
                    .dispatch(&request, body, &mut send, &mut SizeCache::new())
                    .await
            })
            .await
            .unwrap();
        driving.await.unwrap().unwrap();
    };
    let client = async {
        let (dial, driver) = Dial::establish(&Clock, Clock.deadline(None), async {
            Ok::<_, io::Error>(Connected {
                authority: Authority::parse(&authority).unwrap(),
                socket: Io(TcpStream::connect(address).await?),
            })
        })
        .await
        .unwrap();
        let endpoint = dial.endpoint.clone();
        let driving = spawn_local(driver.run());
        round_trip(dial, codec).await;
        endpoint.shutdown();
        driving.await.unwrap().unwrap();
    };
    tokio::join!(server, client);
}

#[tokio::test]
async fn http1_protobuf_and_protojson() {
    timeout(WATCHDOG, async {
        for codec in [Codec::Proto, Codec::Json] {
            http1(codec).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn http2_protobuf_and_protojson() {
    LocalSet::new()
        .run_until(timeout(WATCHDOG, async {
            for codec in [Codec::Proto, Codec::Json] {
                http2(codec).await;
            }
        }))
        .await
        .unwrap();
}

mod response_reader;
