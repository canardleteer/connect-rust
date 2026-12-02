#![no_std]

//! Single-threaded HTTP/2 for generated Connect calls.
//!
//! The caller drives a connected socket and polls the stream halves
//! on the same executor thread. Give each socket its own [`Endpoint`]. Feed
//! received bytes through [`Endpoint::input`] and pass successful socket writes
//! to [`Endpoint::output`]. Use [`Endpoint::watch_driver`] before checking socket
//! readiness so stream operations can wake the driver. Call
//! [`Endpoint::disconnected`] when the socket ends, including on driver errors.
//!
//! The caller supplies the socket, deadlines, and per-call message storage.
//! For HTTPS, the caller also configures TLS and verifies certificates.
//! The adapter bounds connection and stream credit with [`CONFIG`]. It releases
//! receive credit as the application reads a body and resets individual streams
//! when their generated calls are canceled.
//! Enable the `unary` feature for bare-body unary Connect calls.
//! Use `UnaryExchange::dispatch_with_get` to accept cacheable Connect GET.
//! Enable `grpc` for native protobuf gRPC, with `unary` for unary calls.
//! Use [`Dial::establish`] to drive a new client socket through the HTTP/2
//! handshake under the same deadline as address lookup and dialing.
#![forbid(unsafe_code)]

extern crate alloc;

use alloc::{collections::VecDeque, rc::Rc, string::String, vec::Vec};
use core::{
    cell::RefCell,
    future::poll_fn,
    task::{Context, Poll, Waker},
};

use connectrpc_portable::{
    Header,
    connection::{Authority, Scheme},
    streaming::{
        CallError, ResponseHead, ResponseTransport, UploadRequest, WireResponseHead,
        bidirectional::{ClientTransport, ResetStream, ResponseBody},
    },
    transport::{BodyError, BodyRead, BodyWrite, TransportError},
};
use h2_net::{
    ErrorCode,
    conn::{
        Client, ClientConn, Config, ConnError, Connection, Event, RequestParts, Role,
        Scheme as WireScheme, SendError, Server, ServerConn,
    },
    frame::StreamId,
};
use http_net::OwnedRequestHead;

#[cfg(feature = "auto-reconnect")]
mod auto_reconnect;
#[cfg(feature = "auto-reconnect")]
pub use auto_reconnect::{AutoPool, ReconnectError, ReconnectHandler, ReconnectPolicy};
#[cfg(feature = "grpc")]
mod grpc;
mod pool;
mod setup;
mod streaming;
#[cfg(feature = "unary")]
mod unary;
#[cfg(all(feature = "grpc", feature = "unary"))]
pub use grpc::GrpcUnaryError;
pub use pool::{Pool, RegistrationError, Reservation};
pub use setup::{Driver, DriverError, InvalidKeepalive, Keepalive, SetupError, Socket};
#[cfg(feature = "grpc-web")]
mod web;
#[cfg(feature = "grpc-web")]
pub use web::{GrpcWebDial, GrpcWebExchange, GrpcWebRx};

#[cfg(feature = "grpc")]
pub use grpc::{GrpcDial, GrpcError, GrpcExchange, GrpcRx, GrpcStreamingExchange, GrpcTx};
pub use streaming::StreamingExchange;
#[cfg(feature = "unary")]
pub use unary::{UnaryBody, UnaryError, UnaryExchange};

/// Initial receive window per stream, in bytes.
pub const WINDOW: u32 = 65_535;
/// Configured output buffer limit, in bytes.
pub const MAX_OUTPUT: u32 = 4096;
/// Two-stream configuration. Reading a body releases receive credit.
pub const CONFIG: Config = Config::new()
    .max_concurrent_streams(2)
    .stream_window(WINDOW)
    .connection_window(2 * WINDOW)
    .max_output(MAX_OUTPUT)
    .max_unread_answers(16)
    .max_header_block(4096)
    .max_header_list_size(4096)
    .auto_release(false);

const STREAMS: usize = 2;
const FRAME_HEADER_BYTES: usize = 9;
const SEGMENT: usize = 2048;
/// Bytes in the receive blocks for a full, unconsumed stream window.
pub const WINDOW_STORAGE: usize = (WINDOW as usize).div_ceil(SEGMENT) * SEGMENT;

/// Cumulative wire I/O and high-water marks for one connection.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    /// Bytes fed to the HTTP/2 engine.
    pub received: usize,
    /// DATA bytes copied to receive blocks.
    pub data_copies: usize,
    /// Bytes copied to application buffers.
    pub read_copies: usize,
    /// Bytes moved to compact partially consumed blocks.
    pub shifted_receive: usize,
    /// Bytes accepted by the socket writer.
    pub sent: usize,
    /// Bytes remaining after writes and shifted inside the engine.
    pub shifted: usize,
    /// Largest pending output observed by the socket writer.
    pub peak_output: usize,
    /// Largest aggregate queued application body data.
    pub peak_queued: usize,
    /// Write polls blocked by flow credit or pending output.
    pub write_stalls: usize,
    /// Resets received from the peer.
    pub remote_resets: usize,
}

/// Failure from the adapter or its HTTP/2 engine.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid native gRPC headers or terminal status.
    #[cfg(feature = "grpc")]
    #[error(transparent)]
    Grpc(#[from] GrpcError),
    /// The engine could not send a frame.
    #[error(transparent)]
    Engine(#[from] SendError),
    /// The engine terminated the connection.
    #[error(transparent)]
    Connection(#[from] ConnError),
    /// The stream ended with an HTTP/2 error other than cancellation.
    #[error("HTTP/2 stream reset: {0:?}")]
    Reset(ErrorCode),
    /// All local stream slots are occupied.
    #[error("HTTP/2 exceeded the adapter's stream capacity")]
    Capacity,
    /// The pool has no connection that can accept streams.
    #[error("HTTP/2 pool has no available connection")]
    NoConnection,
    /// The engine could not accept the supplied input.
    #[error("HTTP/2 input accepted {actual} of {expected} bytes")]
    Input { expected: usize, actual: usize },
    /// Data exceeded the stream receive window.
    #[error("HTTP/2 receive would queue {size} bytes")]
    Receive { size: usize },
    /// Receive block allocation failed.
    #[error("unable to allocate {capacity} bytes for HTTP/2 receive")]
    Allocation { capacity: usize },
}

type Fields = Vec<(String, Vec<u8>)>;

fn header_views(fields: &Fields) -> Vec<Header<'_>> {
    fields
        .iter()
        .map(|(name, value)| Header::new(name, value))
        .collect()
}

fn copy_headers(fields: &h2_net::hpack::HeaderList) -> Fields {
    fields
        .iter()
        .filter(|field| !field.name.starts_with(b":"))
        .map(|field| {
            let name = core::str::from_utf8(field.name).expect("HTTP/2 field name");
            (name.into(), field.value.to_vec())
        })
        .collect()
}

/// Receive credit bounds the queued bytes. Fixed blocks keep growth from
/// requesting two overlapping window-sized allocations on bare metal.
#[derive(Default)]
struct Queue {
    blocks: VecDeque<Vec<u8>>,
    consumed: usize,
    len: usize,
}

impl Queue {
    fn push(&mut self, mut input: &[u8]) -> Result<usize, Error> {
        let size = self.len + input.len();
        if size > WINDOW as usize {
            return Err(Error::Receive { size });
        }
        let mut shifted = 0;
        if self.blocks.len() == 1 && self.consumed != 0 && size <= SEGMENT {
            let block = self.blocks.front_mut().unwrap();
            if block.len() + input.len() > SEGMENT {
                block.copy_within(self.consumed.., 0);
                block.truncate(self.len);
                self.consumed = 0;
                shifted = self.len;
            }
        }
        while !input.is_empty() {
            if self
                .blocks
                .back()
                .is_none_or(|block| block.len() == SEGMENT)
            {
                self.blocks
                    .try_reserve(1)
                    .map_err(|_| Error::Allocation { capacity: SEGMENT })?;
                let mut block = Vec::new();
                block
                    .try_reserve_exact(SEGMENT)
                    .map_err(|_| Error::Allocation { capacity: SEGMENT })?;
                self.blocks.push_back(block);
            }
            let last = self.blocks.back_mut().unwrap();
            let count = input.len().min(SEGMENT - last.len());
            last.extend_from_slice(&input[..count]);
            input = &input[count..];
            self.len += count;
        }
        Ok(shifted)
    }

    fn read(&mut self, output: &mut [u8]) -> usize {
        let size = output.len().min(self.len);
        let mut remaining = &mut output[..size];
        while !remaining.is_empty() {
            let block = self.blocks.front().unwrap();
            let available = &block[self.consumed..];
            let count = remaining.len().min(available.len());
            remaining[..count].copy_from_slice(&available[..count]);
            remaining = &mut remaining[count..];
            self.consumed += count;
            if self.consumed == block.len() {
                self.blocks.pop_front();
                self.consumed = 0;
            }
        }
        self.len -= size;
        size
    }

    fn capacity(&self) -> usize {
        self.blocks.len() * SEGMENT
    }
}

struct Slot {
    id: StreamId,
    request: Option<OwnedRequestHead>,
    response: Option<(u16, Fields)>,
    #[cfg(feature = "grpc")]
    grpc: Option<grpc::InboundTrailers>,
    queued: Queue,
    inbound_end: bool,
    outbound_end: bool,
    error: Option<TransportError<Error>>,
    writer_canceled: bool,
    halves: u8,
    reader: Option<Waker>,
    #[cfg(feature = "grpc")]
    canceled: Option<Waker>,
    writer: Option<Waker>,
}

impl Slot {
    fn new(id: StreamId) -> Self {
        Self {
            id,
            request: None,
            response: None,
            #[cfg(feature = "grpc")]
            grpc: None,
            queued: Queue::default(),
            inbound_end: false,
            outbound_end: false,
            error: None,
            writer_canceled: false,
            halves: 2,
            reader: None,
            #[cfg(feature = "grpc")]
            canceled: None,
            writer: None,
        }
    }

    fn receive(&mut self, data: &[u8], ended: bool) -> Result<usize, Error> {
        let shifted = self.queued.push(data)?;
        self.inbound_end = ended;
        wake(&mut self.reader);
        Ok(shifted)
    }

    fn cancel(&mut self, error: TransportError<Error>) {
        if self.error.is_none() {
            self.error = Some(error);
        }
        self.queued = Queue::default();
        self.request = None;
        self.response = None;
        #[cfg(feature = "grpc")]
        {
            self.grpc = None;
        }
        wake(&mut self.reader);
        wake(&mut self.writer);
        #[cfg(feature = "grpc")]
        wake(&mut self.canceled);
    }

    fn error(&self) -> Result<(), TransportError<Error>> {
        match self.error {
            None => Ok(()),
            Some(TransportError::Io(error)) => Err(TransportError::Io(error)),
            Some(TransportError::Truncated) => Err(TransportError::Truncated),
            Some(_) => Err(TransportError::Canceled),
        }
    }
}

fn wake(slot: &mut Option<Waker>) {
    if let Some(waker) = slot.take() {
        waker.wake();
    }
}

fn watch(slot: &mut Option<Waker>, cx: &Context<'_>) {
    if let Some(waker) = slot {
        waker.clone_from(cx.waker());
    } else {
        *slot = Some(cx.waker().clone());
    }
}

struct State<R: Role> {
    engine: Connection<R>,
    slots: Vec<Slot>,
    driver: Option<Waker>,
    acceptor: Option<Waker>,
    ended: bool,
    closing: bool,
    shutdown_pending: bool,
    ping_ack: Option<[u8; 8]>,
    stats: Stats,
}

impl<R: Role> State<R> {
    fn slot(&mut self, id: StreamId) -> Result<&mut Slot, TransportError<Error>> {
        self.slots
            .iter_mut()
            .find(|slot| slot.id == id)
            .ok_or(TransportError::Canceled)
    }

    fn reset(&mut self, id: StreamId, code: ErrorCode) {
        if let Ok(slot) = self.slot(id) {
            slot.cancel(TransportError::Canceled);
        }
        self.engine.reset(id, code);
        wake(&mut self.driver);
        wake(&mut self.acceptor);
    }

    fn release_half(&mut self, id: StreamId) {
        if let Some(index) = self.slots.iter().position(|slot| slot.id == id) {
            let slot = &mut self.slots[index];
            slot.halves -= 1;
            if slot.halves == 0 {
                let slot = self.slots.swap_remove(index);
                if !(slot.inbound_end && slot.outbound_end) {
                    let code = if !R::CLIENT && slot.outbound_end {
                        ErrorCode::NO_ERROR
                    } else {
                        ErrorCode::CANCEL
                    };
                    self.reset(id, code);
                }
            }
        }
    }

    fn events(&mut self) -> Result<(), Error> {
        while let Some(event) = self.engine.poll()? {
            let slots = &mut self.slots;
            match event {
                Event::Request {
                    stream,
                    head,
                    end_stream,
                    ..
                } => {
                    if self.closing || slots.len() == STREAMS {
                        self.engine.reset(stream, ErrorCode::REFUSED_STREAM);
                    } else {
                        let mut slot = Slot::new(stream);
                        slot.request = Some(head);
                        slot.inbound_end = end_stream;
                        slots.push(slot);
                        wake(&mut self.acceptor);
                    }
                }
                Event::Response {
                    stream,
                    status,
                    fields,
                    end_stream,
                } => {
                    if let Some(slot) = slots
                        .iter_mut()
                        .find(|slot| slot.id == stream && slot.error.is_none())
                    {
                        slot.response = Some((status, copy_headers(fields)));
                        #[cfg(feature = "grpc")]
                        if let Some(grpc) = &mut slot.grpc {
                            grpc.head_ended = end_stream;
                        }
                        slot.inbound_end = end_stream;
                        wake(&mut slot.reader);
                    }
                }
                Event::Data {
                    stream,
                    data,
                    end_stream,
                } => {
                    if let Some(slot) = slots
                        .iter_mut()
                        .find(|slot| slot.id == stream && slot.error.is_none())
                    {
                        self.stats.shifted_receive = self
                            .stats
                            .shifted_receive
                            .saturating_add(slot.receive(data, end_stream)?);
                        self.stats.data_copies = self.stats.data_copies.saturating_add(data.len());
                        let queued = slots.iter().map(|slot| slot.queued.len).sum();
                        self.stats.peak_queued = self.stats.peak_queued.max(queued);
                    }
                }
                Event::Trailers {
                    stream,
                    fields: _fields,
                } => {
                    if let Some(slot) = slots
                        .iter_mut()
                        .find(|slot| slot.id == stream && slot.error.is_none())
                    {
                        #[cfg(feature = "grpc")]
                        if let Some(grpc) = &mut slot.grpc {
                            grpc.fields = Some(copy_headers(_fields));
                        }
                        slot.inbound_end = true;
                        wake(&mut slot.reader);
                    }
                }
                Event::Reset {
                    stream,
                    code,
                    remote,
                } => {
                    self.stats.remote_resets =
                        self.stats.remote_resets.saturating_add(usize::from(remote));
                    if let Some(index) = slots.iter().position(|slot| slot.id == stream) {
                        let slot = &mut slots[index];
                        if slot.request.is_some() {
                            slots.swap_remove(index);
                        } else if R::CLIENT && slot.inbound_end && code == ErrorCode::NO_ERROR {
                            slot.writer_canceled = true;
                            wake(&mut slot.writer);
                        } else if code != ErrorCode::CANCEL {
                            slot.cancel(TransportError::Io(Error::Reset(code)));
                        } else {
                            slot.cancel(TransportError::Canceled);
                        }
                    }
                }
                Event::Writable { stream } => {
                    if let Ok(slot) = self.slot(stream) {
                        wake(&mut slot.writer);
                    }
                }
                Event::PingAck { payload } => {
                    self.ping_ack = Some(payload);
                    wake(&mut self.driver);
                }
                Event::GoAway { .. } => {
                    self.closing = true;
                    wake(&mut self.acceptor);
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// Admission and transport state for a client or server endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lifecycle {
    /// The peer has yet to acknowledge the initial SETTINGS.
    Handshaking,
    /// The SETTINGS exchange has progressed far enough for pool admission.
    Ready,
    /// A local shutdown or peer GOAWAY has stopped admission.
    Draining,
    /// The socket owner has disconnected the endpoint.
    Closed,
}

/// Shared connection state. Each method releases its borrow before yielding.
pub struct Endpoint<R: Role> {
    state: Rc<RefCell<State<R>>>,
    scheme: Scheme,
}

impl<R: Role> Clone for Endpoint<R> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            scheme: self.scheme,
        }
    }
}

impl<R: Role> Endpoint<R> {
    fn new(engine: Connection<R>, scheme: Scheme) -> Self {
        Self {
            state: Rc::new(RefCell::new(State {
                engine,
                slots: Vec::new(),
                driver: None,
                acceptor: None,
                ended: false,
                closing: false,
                shutdown_pending: false,
                ping_ack: None,
                stats: Stats::default(),
            })),
            scheme,
        }
    }

    /// Report whether the endpoint can admit new calls or is retiring.
    /// Individual streams remain subject to local and peer limits.
    pub fn lifecycle(&self) -> Lifecycle {
        let state = self.state.borrow();
        if state.ended {
            Lifecycle::Closed
        } else if state.closing {
            Lifecycle::Draining
        } else if state.engine.settings_acked() {
            Lifecycle::Ready
        } else {
            Lifecycle::Handshaking
        }
    }

    /// Whether the connection is ready for pool admission.
    pub fn is_ready(&self) -> bool {
        self.lifecycle() == Lifecycle::Ready
    }

    /// Register the driver waker for output and receive-credit changes.
    pub fn watch_driver(&self, cx: &Context<'_>) {
        watch(&mut self.state.borrow_mut().driver, cx);
    }

    /// Feed one socket read and route all available engine events.
    ///
    /// # Errors
    ///
    /// Returns an error if input does not fit or the connection fails. Use
    /// bounded socket reads and drain pending output between reads. Close the
    /// connection and call [Self::disconnected] after an error.
    pub fn input(&self, input: &[u8]) -> Result<(), Error> {
        let mut state = self.state.borrow_mut();
        let count = state.engine.feed(input);
        if count != input.len() {
            return Err(Error::Input {
                expected: input.len(),
                actual: count,
            });
        }
        state.stats.received = state.stats.received.saturating_add(count);
        state.events()?;
        if state.shutdown_pending && state.engine.settings_acked() {
            state.shutdown_pending = false;
            state.engine.shutdown();
            wake(&mut state.driver);
        }
        Ok(())
    }

    /// Pass pending bytes to one synchronous socket write and consume its count.
    ///
    /// The callback must not re-enter this endpoint.
    ///
    /// # Errors
    ///
    /// Propagates the writer's error without consuming any bytes.
    ///
    /// # Panics
    ///
    /// Panics if the writer reports more bytes than it received.
    pub fn output<E>(&self, write: impl FnOnce(&[u8]) -> Result<usize, E>) -> Result<usize, E> {
        let mut state = self.state.borrow_mut();
        let available = state.engine.output().len();
        if available == 0 {
            return Ok(0);
        }
        let written = write(state.engine.output())?;
        assert!(written <= available);
        if written == 0 {
            return Ok(0);
        }
        state.engine.consume_output(written);
        let stats = &mut state.stats;
        stats.sent = stats.sent.saturating_add(written);
        stats.shifted = stats.shifted.saturating_add(available - written);
        stats.peak_output = stats.peak_output.max(available);
        for slot in &mut state.slots {
            wake(&mut slot.writer);
        }
        Ok(written)
    }

    /// Number of bytes the driver can write to the socket.
    pub fn output_len(&self) -> usize {
        self.state.borrow().engine.output().len()
    }

    fn submit_ping(&self, payload: [u8; 8]) -> Option<usize> {
        let mut state = self.state.borrow_mut();
        if state.engine.submit_ping(payload) {
            state.ping_ack = None;
            Some(state.engine.output().len())
        } else {
            None
        }
    }

    fn ping_acked(&self, payload: [u8; 8]) -> bool {
        self.state.borrow().ping_ack == Some(payload)
    }

    /// Start a graceful HTTP/2 shutdown. Keep driving the socket until done.
    pub fn shutdown(&self) {
        let mut state = self.state.borrow_mut();
        if state.ended {
            return;
        }
        state.closing = true;
        // h2-net's shutdown transition assumes the initial preface has
        // already been parsed. Admission closes immediately either way.
        if state.engine.settings_acked() {
            state.engine.shutdown();
        } else {
            state.shutdown_pending = true;
        }
        wake(&mut state.acceptor);
        wake(&mut state.driver);
    }

    /// Whether the engine has finished and all pending output was consumed.
    pub fn is_done(&self) -> bool {
        let state = self.state.borrow();
        state.engine.is_done() && state.engine.output().is_empty()
    }

    /// Notify waiting operations after the driver has released the socket.
    pub fn disconnected(&self) {
        let mut state = self.state.borrow_mut();
        state.ended = true;
        state.driver = None;
        state.engine.close(ErrorCode::NO_ERROR);
        let pending = state.engine.output().len();
        state.engine.consume_output(pending);
        // Heads still in the accept queue have no application-owned halves.
        state.slots.retain(|slot| slot.request.is_none());
        for slot in &mut state.slots {
            if !slot.inbound_end {
                slot.cancel(TransportError::Truncated);
            }
            wake(&mut slot.writer);
            #[cfg(feature = "grpc")]
            wake(&mut slot.canceled);
        }
        wake(&mut state.acceptor);
    }

    fn is_retired(&self) -> bool {
        let state = self.state.borrow();
        state.ended && state.slots.is_empty()
    }

    /// Snapshot the connection counters.
    pub fn stats(&self) -> Stats {
        self.state.borrow().stats
    }

    /// Return the number of adapter slots and the engine stream count.
    pub fn active(&self) -> (usize, usize) {
        let state = self.state.borrow();
        (state.slots.len(), state.engine.open_streams())
    }

    /// Return queued body bytes and reserved receive block bytes.
    pub fn queued(&self) -> (usize, usize) {
        let state = self.state.borrow();
        (
            state.slots.iter().map(|slot| slot.queued.len).sum(),
            state.slots.iter().map(|slot| slot.queued.capacity()).sum(),
        )
    }

    fn halves(&self, id: StreamId) -> (Tx<R>, Rx<R>) {
        (
            Tx {
                endpoint: self.clone(),
                id,
            },
            Rx {
                endpoint: self.clone(),
                id,
            },
        )
    }
}

/// Client transport for generated Connect calls.
pub struct Dial {
    /// Shared endpoint for the caller's socket driver.
    pub endpoint: Endpoint<Client>,
    /// HTTP authority for outgoing requests.
    pub authority: String,
}

#[derive(Clone, Copy)]
enum RequestMethod {
    Post,
    #[cfg(feature = "unary")]
    Get,
}

impl Dial {
    /// Create a dial for cleartext HTTP/2 with the supplied wire authority.
    pub fn new(authority: String) -> Self {
        Self {
            endpoint: Endpoint::client(),
            authority,
        }
    }

    /// Start a client endpoint with the scheme and wire authority from `authority`.
    pub fn with_authority(authority: Authority<'_>) -> Self {
        Self {
            endpoint: Endpoint::client_with_scheme(authority.scheme()),
            authority: authority.as_str().into(),
        }
    }

    /// The scheme used by this dial's endpoint for outgoing requests.
    pub const fn scheme(&self) -> Scheme {
        self.endpoint.scheme
    }

    fn open_stream<'a>(
        &self,
        method: RequestMethod,
        path: &str,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Result<(Tx<Client>, Rx<Client>), TransportError<Error>> {
        self.endpoint
            .open_stream(&self.authority, method, path, fields)
    }
}

impl Endpoint<Client> {
    fn open_stream<'a>(
        &self,
        authority: &str,
        method: RequestMethod,
        path: &str,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Result<(Tx<Client>, Rx<Client>), TransportError<Error>> {
        let fields: Vec<_> = fields.map(|field| (field.name, field.value)).collect();
        self.open_stream_fields(authority, method, path, &fields)
    }

    fn open_stream_fields(
        &self,
        authority: &str,
        method: RequestMethod,
        path: &str,
        fields: &[(&str, &[u8])],
    ) -> Result<(Tx<Client>, Rx<Client>), TransportError<Error>> {
        let mut state = self.state.borrow_mut();
        if state.ended || state.closing {
            return Err(TransportError::Io(Error::NoConnection));
        }
        if state.slots.len() == STREAMS {
            return Err(TransportError::Io(Error::Capacity));
        }
        let (method, end_stream) = match method {
            RequestMethod::Post => ("POST", false),
            #[cfg(feature = "unary")]
            RequestMethod::Get => ("GET", true),
        };
        let id = state
            .engine
            .send_request(
                &RequestParts {
                    method,
                    scheme: match self.scheme {
                        Scheme::Http => WireScheme::Http,
                        Scheme::Https => WireScheme::Https,
                    },
                    authority,
                    path,
                    fields,
                },
                end_stream,
            )
            .map_err(|error| TransportError::Io(error.into()))?;
        let mut slot = Slot::new(id);
        slot.outbound_end = end_stream;
        state.slots.push(slot);
        wake(&mut state.driver);
        Ok(self.halves(id))
    }
}

impl ClientTransport for Dial {
    type Error = Error;
    type Send<'a> = Tx<Client>;
    type Receive<'a> = Rx<Client>;

    async fn open(
        &self,
        request: UploadRequest<'_>,
    ) -> Result<(Tx<Client>, Rx<Client>), CallError<Error>> {
        Ok(self
            .open_stream(RequestMethod::Post, request.path(), request.headers())
            .map_err(BodyError::Transport)?)
    }
}

impl Endpoint<Client> {
    /// Create a cleartext client endpoint using [CONFIG].
    pub fn client() -> Self {
        Self::client_with_scheme(Scheme::Http)
    }

    fn client_with_scheme(scheme: Scheme) -> Self {
        Self::new(ClientConn::new(CONFIG), scheme)
    }
}

impl Endpoint<Server> {
    /// Create a server endpoint using [CONFIG].
    pub fn server() -> Self {
        Self::new(ServerConn::new(CONFIG), Scheme::Http)
    }

    /// Wait for a request head and its read/write halves, or connection end.
    pub async fn accept(&self) -> Option<(OwnedRequestHead, Rx<Server>, Tx<Server>)> {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            for slot in &mut state.slots {
                if let Some(head) = slot.request.take() {
                    let (tx, rx) = self.halves(slot.id);
                    return Poll::Ready(Some((head, rx, tx)));
                }
            }
            if state.ended || state.closing || state.engine.is_done() {
                return Poll::Ready(None);
            }
            watch(&mut state.acceptor, cx);
            Poll::Pending
        })
        .await
    }
}

/// Writable half of an HTTP/2 stream.
pub struct Tx<R: Role> {
    endpoint: Endpoint<R>,
    id: StreamId,
}

impl<R: Role> BodyWrite for Tx<R> {
    type Error = Error;

    async fn write(&mut self, input: &[u8]) -> Result<usize, TransportError<Error>> {
        poll_fn(|cx| {
            let mut state = self.endpoint.state.borrow_mut();
            state.slot(self.id)?.error()?;
            if state.ended || state.slot(self.id)?.writer_canceled {
                return Poll::Ready(Err(TransportError::Canceled));
            }
            let space = (MAX_OUTPUT as usize)
                .saturating_sub(state.engine.output().len() + FRAME_HEADER_BYTES);
            let count = if space == 0 {
                0
            } else {
                state
                    .engine
                    .send_data(self.id, &input[..input.len().min(space)], false)
                    .map_err(|err| TransportError::Io(err.into()))?
            };
            if count > 0 || input.is_empty() {
                wake(&mut state.driver);
                return Poll::Ready(Ok(count));
            }
            state.stats.write_stalls = state.stats.write_stalls.saturating_add(1);
            watch(&mut state.slot(self.id)?.writer, cx);
            Poll::Pending
        })
        .await
    }

    async fn finish(&mut self) -> Result<(), TransportError<Error>> {
        let mut state = self.endpoint.state.borrow_mut();
        state.slot(self.id)?.error()?;
        if state.slot(self.id)?.writer_canceled {
            return Err(TransportError::Canceled);
        }
        state
            .engine
            .send_data(self.id, &[], true)
            .map_err(|err| TransportError::Io(err.into()))?;
        state.slot(self.id)?.outbound_end = true;
        wake(&mut state.driver);
        Ok(())
    }
}

impl Tx<Server> {
    fn write_head<'a>(
        &self,
        status: u16,
        fields: impl Iterator<Item = Header<'a>>,
    ) -> Result<(), TransportError<Error>> {
        let mut state = self.endpoint.state.borrow_mut();
        state.slot(self.id)?.error()?;
        let fields: Vec<_> = fields.map(|field| (field.name, field.value)).collect();
        state
            .engine
            .send_headers(self.id, status, &fields, false)
            .map_err(|err| TransportError::Io(err.into()))?;
        wake(&mut state.driver);
        Ok(())
    }
}

impl ResponseTransport for Tx<Server> {
    async fn start_response(
        &mut self,
        head: WireResponseHead<'_>,
    ) -> Result<(), TransportError<Error>> {
        self.write_head(head.status, head.headers())
    }
}

impl<R: Role> ResetStream for Tx<R> {
    fn reset(&mut self) {
        let mut state = self.endpoint.state.borrow_mut();
        // A peer can finish the response and then reset its request side.
        // Leave that complete response available to the receiving half.
        if !state.slot(self.id).is_ok_and(|slot| slot.writer_canceled) {
            state.reset(self.id, ErrorCode::CANCEL);
        }
    }
}

impl<R: Role> Drop for Tx<R> {
    fn drop(&mut self) {
        self.endpoint.state.borrow_mut().release_half(self.id);
    }
}

/// Readable half of an HTTP/2 stream.
pub struct Rx<R: Role> {
    endpoint: Endpoint<R>,
    id: StreamId,
}

impl<R: Role> BodyRead for Rx<R> {
    type Error = Error;

    async fn read(&mut self, output: &mut [u8]) -> Result<usize, TransportError<Error>> {
        poll_fn(|cx| {
            let mut state = self.endpoint.state.borrow_mut();
            let slot = state.slot(self.id)?;
            slot.error()?;
            if slot.queued.len != 0 {
                let count = slot.queued.read(output);
                state.engine.release(self.id, count);
                state.stats.read_copies = state.stats.read_copies.saturating_add(count);
                wake(&mut state.driver);
                return Poll::Ready(Ok(count));
            }
            if slot.inbound_end || output.is_empty() {
                return Poll::Ready(Ok(0));
            }
            watch(&mut slot.reader, cx);
            Poll::Pending
        })
        .await
    }
}

impl Rx<Client> {
    async fn take_head(&mut self) -> Result<(u16, Fields), TransportError<Error>> {
        poll_fn(|cx| {
            let mut state = self.endpoint.state.borrow_mut();
            let slot = state.slot(self.id)?;
            slot.error()?;
            if let Some(response) = slot.response.take() {
                return Poll::Ready(Ok(response));
            }
            watch(&mut slot.reader, cx);
            Poll::Pending
        })
        .await
    }
}

impl ResponseBody for Rx<Client> {
    async fn receive_head(&mut self, head: &mut ResponseHead<'_>) -> Result<(), CallError<Error>> {
        let (status, fields) = self.take_head().await.map_err(BodyError::Transport)?;
        head.accept(status, &header_views(&fields))?;
        Ok(())
    }
}

impl<R: Role> ResetStream for Rx<R> {
    fn reset(&mut self) {
        self.endpoint
            .state
            .borrow_mut()
            .reset(self.id, ErrorCode::CANCEL);
    }
}

impl<R: Role> Drop for Rx<R> {
    fn drop(&mut self) {
        self.endpoint.state.borrow_mut().release_half(self.id);
    }
}
