use super::*;
use connectrpc_portable::{
    streaming::{self, Method},
    transport::{BodyError, TransportError},
};
use std::sync::Arc;
use tokio_rustls::{TlsAcceptor, TlsConnector, rustls};

const LIMIT: usize = 4096;
const METHOD: Method<Payload, Payload> = Method::new("/loopback.Echo/Stream").with_json();
const HEAD: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: application/connect+json\r\nTransfer-Encoding: chunked\r\n\r\n";

#[derive(Clone, Copy, Debug)]
enum Case {
    Exact,
    Over,
    ShortScratch,
    ReadFailure,
}

fn response(case: Case, chunk: usize) -> Vec<u8> {
    let mut body = vec![0];
    let len = LIMIT + usize::from(matches!(case, Case::Over));
    body.extend_from_slice(&(len as u32).to_be_bytes());
    if matches!(case, Case::ReadFailure) {
        body.truncate(4);
    } else {
        let mut json = br#"{"text":"x"}"#.to_vec();
        json.resize(len, b' ');
        body.extend(json);
        body.extend_from_slice(b"\x02\0\0\0\x02{}");
    }
    let mut wire = HEAD.to_vec();
    for part in body.chunks(chunk) {
        wire.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
        wire.extend_from_slice(part);
        wire.extend_from_slice(b"\r\n");
    }
    if !matches!(case, Case::ReadFailure) {
        wire.extend_from_slice(b"0\r\n\r\n");
    }
    wire
}

// Substitute a distinctive transport failure at the end of the scripted input.
struct Reader<R>(R, bool);
impl<R> ErrorType for Reader<R> {
    type Error = io::Error;
}
impl<R: AsyncRead + Unpin> Read for Reader<R> {
    async fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(out).await?;
        if n == 0 && self.1 && !out.is_empty() {
            return Err(io::Error::from(io::ErrorKind::ConnectionReset));
        }
        Ok(n)
    }
}

async fn check(input: impl AsyncRead + Unpin, case: Case) {
    let mut head = [0; 512];
    let mut client = streaming::Client::new(
        connectrpc_portable_http1::Client::new(
            "localhost",
            Reader(input, matches!(case, Case::ReadFailure)),
            Io(tokio::io::sink()),
            &mut head,
            Clock,
        ),
        Limits {
            max_response_bytes: LIMIT,
            ..Limits::default()
        },
    );
    let mut stream = client
        .server_stream(
            &METHOD,
            &Payload::default(),
            streaming::CallOptions {
                codec: Codec::Json,
                ..Default::default()
            },
            &mut [0; 64],
            &mut SizeCache::new(),
        )
        .await
        .unwrap();
    let mut storage = [0; LIMIT];
    let len = LIMIT - usize::from(matches!(case, Case::ShortScratch));
    let result = stream.next(&mut storage[..len]).await;
    if matches!(case, Case::Exact) {
        assert_eq!(result.unwrap().unwrap().into_owned().unwrap().text, "x");
        assert!(stream.next(&mut storage).await.unwrap().is_none());
        assert_eq!(stream.trailers().unwrap().iter().count(), 0);
        return;
    }
    let error = result.err().expect("next must fail");
    match (case, error.body_error()) {
        (Case::Over, Some(BodyError::Limit(LIMIT))) => {}
        (Case::ShortScratch, Some(BodyError::OutputTooSmall(n))) => assert_eq!(*n, len),
        (
            Case::ReadFailure,
            Some(BodyError::Transport(TransportError::Io(connectrpc_portable_http1::Error::Io(e)))),
        ) => assert_eq!(e.kind(), io::ErrorKind::ConnectionReset),
        _ => panic!("{case:?}: {error:?}"),
    }
}

fn tls() -> (TlsAcceptor, TlsConnector) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = identity.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    let server = rustls::ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key.into())
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let client = rustls::ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
        .with_root_certificates(roots)
        .with_no_client_auth();
    (Arc::new(server).into(), Arc::new(client).into())
}

#[tokio::test]
async fn response_limits_and_original_io_error_across_http_chunks_and_tls_records() {
    let (acceptor, connector) = tls();
    for chunk in [1, 4, 4096] {
        for record in [None, Some(31), Some(1024)] {
            for case in [
                Case::Exact,
                Case::Over,
                Case::Exact,
                Case::ShortScratch,
                Case::Exact,
                Case::ReadFailure,
                Case::Exact,
            ] {
                let wire = response(case, chunk);
                if let Some(record) = record {
                    let (server, client) = tokio::io::duplex(8192);
                    let send = async {
                        let mut tls = acceptor.accept(server).await.unwrap();
                        for part in wire.chunks(record) {
                            tls.write_all(part).await.unwrap();
                            tls.flush().await.unwrap();
                        }
                        tls.shutdown().await.unwrap();
                    };
                    let receive = async {
                        let mut tls = connector
                            .connect("localhost".try_into().unwrap(), client)
                            .await
                            .unwrap();
                        check(&mut tls, case).await;
                        // Drain the fixture's remaining writes after an early limit error.
                        tokio::io::copy(&mut tls, &mut tokio::io::sink())
                            .await
                            .unwrap();
                    };
                    tokio::join!(send, receive);
                } else {
                    check(wire.as_slice(), case).await;
                }
            }
        }
    }
}
