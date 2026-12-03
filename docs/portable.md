# Portable ConnectRPC

`connectrpc-portable` provides Connect clients and servers for `no_std` targets
with `alloc`. The runtime and both HTTP adapters require Rust 1.100. The
application supplies the socket and any TLS setup. The adapters handle HTTP
framing, and the application drives I/O and enforces deadlines. A handler can
borrow local state across awaits on a single task.

- `unary` is enabled by default and supports generated unary clients and servers.
- `streaming` adds Connect envelope framing for server-streaming and
  client-streaming calls. It can be enabled independently of `unary`.
- `bidirectional` enables `streaming` and adds split request and response streams.
- `json` adds ProtoJSON message codecs. Connect status bodies and terminal
  responses use JSON regardless of this setting.

The binary codecs and scratch buffers remain available with all RPC features
disabled. This build also exposes the runtime's limit and status types.
Both HTTP adapters use identity encoding by default and support opt-in
cacheable GET for side-effect-free unary methods.

## Generate bindings

Point the consumer at the `connectrpc-portable` package and use
`buffa` and `buffa-types` with their default features disabled. In a binary
consumer using `connectrpc-build`, select the profile in `build.rs`.

```rust,ignore
connectrpc_build::Config::new()
    .profile(connectrpc_build::Profile::Portable)
    .generate_json(false)
    .files(&["proto/example/v1/echo.proto"])
    .includes(&["proto"])
    .include_file("proto.rs")
    .compile()?;
```

For split generation, run the Buffa plugins to generate messages and views,
then pass `profile=portable` and the message module mapping to
`protoc-gen-connect-rust`. These are the options for the Connect plugin in
`buf.gen.yaml`.

```yaml
opt: [profile=portable, "buffa_module=crate::proto"]
```

To use ProtoJSON, define a consumer Cargo feature forwarding to
`connectrpc-portable/json` and `buffa-types/json` when the schema uses
well-known types. Generate Buffa serde implementations when that feature
is active, and pass its name to `Config::portable_json_feature("json")`
or `portable_json_feature=json` in the plugin options. Each generated
method descriptor then includes the message codec for that build.

Generated `_SPEC` constants expose `path()` for the case-sensitive HTTP route,
`full_name()` for the protobuf name (for example, `example.v1.Echo.Ping`),
and `stream_type()` for the RPC shape. `idempotency_level()` reports the
protobuf option, with `Unknown` as the default. A descriptor created with
`Method::new(path)` starts with no protobuf name or shape. The generated
call methods use HTTP POST.

Each generated service also exposes a `_ROUTES` table for its enabled
bindings. Register a table with a service key in `Registry`, then look up
the request's exact path to select a generated server. A conflict returns
the duplicate path and preserves the previous registrations.

## Drive a unary exchange

The generated client wraps `unary::Client::new(adapter, limits)`.
Supply a request message, `CallOptions`, and `ClientBuffers` to a typed
method. `CallOptions::codec` defaults to protobuf. A client adapter
implements `ClientTransport::exchange` by sending a POST using the
`WireRequest` fields, passing the final response head to
`ResponseReceiver::set_head`, then reading the body through
`ResponseReceiver::read`. A body reader reports zero at the end of a
complete HTTP body and reports truncated HTTP framing as a transport
error. The adapter applies the timeout across the exchange and owns the
connection disposition when the future is dropped.

On the server, pass the method, procedure path, and HTTP headers to
`Request::prepare`. Start the adapter's remaining deadline before
reading the body and drive the generated server's `dispatch` future
within that budget. `Request::read` assembles short reads into contiguous
caller storage. `dispatch` selects the handler and returns an encoded
`WireResponse`. Send its status and headers followed by its body.
`transport::write_body` handles short writes and signals end-of-body.
Use `RequestError::reply` for preflight rejections. Forward its headers
as supplied, including when an empty HTTP rejection omits a content
type. Zero wire timeouts are rejected before dispatch. Larger timeouts
must fit in ten decimal digits. Apply checked arithmetic when converting
this budget to adapter ticks or absolute deadlines.

An adapter can attach a borrowed `RequestContext` to a prepared unary or
streaming request with `with_context`. Middleware and the generated handler
can retrieve typed extensions and the absolute deadline through `context()`.
Store the deadline as the adapter's clock instant type and enforce it in the
adapter.

For a unary method with `NO_SIDE_EFFECTS`, use `unary::Client::call_get`
with its generated `_SPEC` and a `GetLimits` budget. On the server, use
`accept_unary_with_get` for HTTP/1.1 or `UnaryExchange::dispatch_with_get`
for HTTP/2. Include the HTTP/2 request EOF check in the caller's
deadline. Generate message maps with a deterministic order when their
contents contribute to a cache key.

Use `Client::with_get_compression` to select GET request and response
codings. On the server, pass a `GetConfig` to
`accept_unary_with_get_config` or `UnaryExchange::dispatch_with_get_config`.
The configuration uses separate compressed-wire budgets for both
directions. `GetLimits` bounds the complete target and the expanded
request. Compression-enabled GET responses vary by `Accept-Encoding`.

Handlers receive `Decoded::Binary` with a view tied to input storage or
`Decoded::Json` with an owned message. `Decoded::into_owned` lets a
message outlive the buffers. If an adapter already holds a `Bytes`
allocation, `binary::decode_owned` can keep that backing with Buffa's
owned-view handle. That handle retains the full backing until it is
dropped. Copy individual fields into their own storage when they must
outlive a larger backing allocation.

## Limits and storage

`Limits` defaults to 8 KiB in each message direction, 4 KiB for error
bodies, and 32 fields or 2 KiB of combined header names and values.
Configure matching wire limits in the HTTP parser before handing headers
to the runtime. `Metadata` preserves repeated fields and provides
unpadded base64 encoding and extraction for names ending in `-bin`.
Unary trailing metadata uses the `trailer-` header prefix on the wire.

Pass fixed slices or use `Scratch::new_in` with a caller-selected
allocator for reusable scratch. A scratch buffer keeps its acquired
capacity until drop. Binary encoding bounds writes and a reused
`buffa::SizeCache` retains sizing storage for nested messages.

**Firmware supplies the global allocator.** Buffa maps, repeated and
nested values, and sizing-cache spills can allocate. Buffa's binary
element budget applies to selected decoded elements. Generated ProtoJSON
uses serde's recursion guard and the wire-byte cap. Buffa's binary budgets
apply to protobuf decoding.

The ProtoJSON encoder stages at most the smaller of the wire-byte limit
and the caller's output capacity. It counts the full encoded length even
after staging fills. If the length exceeds the wire limit, the encoder
returns `JsonError::WireLimit`. If the length fits the wire limit but
exceeds the output capacity, it returns `JsonError::OutputTooSmall`.
Both errors report the full length. The encoder copies into caller output
only on success, so a rejected encode preserves its contents.

Buffa serializers can allocate temporary values separately, such as a
base64 string for a bytes field. Budget global heap space for those
temporaries as well as staging. Global-heap exhaustion can terminate
firmware independently of the recoverable errors from a custom scratch
allocator. Configure Buffa's JSON options and `Any` type registry at
application startup.

## Unary failures

The adapter can reuse a connection after a complete exchange when its
HTTP framing allows it. When the input was abandoned early, drain within
adapter limits or retire the connection. When a write was incomplete,
retire the connection or reset the affected stream if the transport
supports that operation.

| Trigger | Local result and peer-visible behavior | Storage and connection |
| --- | --- | --- |
| Body exceeds a wire limit | Client encoding returns a wire-limit error before sending. A server rejecting a request body can reply with `resource_exhausted` (429). A client that exceeds its response limit gets `BodyError::Limit`. | Release the partial body borrow. Apply early-input cleanup when unread bytes remain. |
| Receive or encode slice is too short | Body or encode error identifies caller capacity. Server-side send failure leaves the adapter with the choice of a bounded error response before sending or closing the call. | Slices stay with the caller. Oversized encodes leave output untouched. |
| Custom scratch allocation fails | `ScratchError::Allocation`. The adapter can fail locally or map it to an RPC status before sending. | Previously acquired scratch stays usable until drop. |
| Binary decode budget or malformed protobuf | Server maps exceeded decode budgets to `resource_exhausted` and malformed protobuf to `invalid_argument` (400). Client reports a Buffa decode error after reading the response. | Decoded data and the body borrow are released on return. |
| Invalid ProtoJSON | Server replies with `invalid_argument`. Client reports a ProtoJSON decode error. | JSON parse temporaries are released when parsing returns. |
| Unsupported content encoding, media type, or HTTP method | Server advertises identity and replies with `unimplemented` (501) for unsupported encoding. Unsupported media and methods receive empty HTTP 415 and HTTP 405 responses, respectively. Client reports a protocol error for an unsupported encoding or a mismatched success media type. | These checks can run before body reads. The adapter handles unread bytes. |
| Unknown procedure | Server replies with `unimplemented` (404). | Release request storage and finish the rejection response. |
| Deadline or cancellation | Adapter reports `TransportError::Deadline` or `Canceled`. A zero timeout receives `deadline_exceeded` (504). | The expired future and its borrows are released. Apply the transport's cleanup rules. |
| Transport loss or partial body | Adapter reports `TransportError::Io` or `Truncated` before message decoding. | Reclaim storage and close the affected connection or stream. |
| Error JSON exceeds the error body budget | Server sends the code alone when it fits. Otherwise it sends the HTTP status with an empty body and the client uses the HTTP fallback mapping. | Caller output stays bounded. A complete response can leave the connection reusable. |

## Streaming envelopes

Use `--no-default-features --features streaming` for envelope framing
without unary. A `streaming::EnvelopeReader` reads five header bytes,
checks the announced length and fills the caller's slice. A returned
`Frame::Message` borrows the slice. Decode it with the message codec and
finish using the borrow before reusing the slice. A `Frame::End` contains
the final error, if any, and trailing metadata. The message directions
use the corresponding request and response limits. Terminal JSON uses
the error-body limit and the metadata count and byte limits.

`EnvelopeWriter::message` writes and flushes one message. The adapter
implements `BodyWrite::flush` when its writer buffers output. Finish a
request with `finish_request` and a response with `finish_response`.
Terminal and unary error JSON stage at most the smaller of
`max_error_bytes` and the supplied output length. Serialization checks
the wire size before writing and preserves terminal trailer order. The
terminal envelope logically ends the response. The adapter drains remaining
HTTP framing within its limits or retires the connection or stream.

An incomplete envelope yields `EnvelopeError::Truncated`. EOF before
the response terminal yields `MissingEnd`. Invalid terminal JSON or
metadata yields `EndStream`. An unrecognized or missing terminal error
code maps to `unknown` and preserves the error message and details.
Dropped pending I/O closes the envelope reader or writer and releases
its borrowed storage. The adapter handles transport cleanup.

## Server-streaming procedures

Select `Config::portable_streaming_feature("streaming")` or
`portable_streaming_feature=streaming` in the plugin options. Forward
that consumer feature to `connectrpc-portable/streaming`. To build
streaming without unary, disable the runtime's default features and
gate the generated unary bindings with `portable_unary_feature`.
Message ProtoJSON uses the same `portable_json_feature` setting for both
procedure shapes.

For a service named `Echo`, the streaming profile generates
`EchoStreamingClient`, `EchoStreamingServer`, and an `EchoStreaming`
handler trait. A typed client method sends its request and opens a
`ServerStream`. The streaming `ClientTransport` writes the one
request with `WireRequest::send`, validates the HTTP head through
`ResponseHead::accept`, and returns a reader that stays attached to
the exchange. Call `ServerStream::next` with receive scratch for each
item. Read leading metadata from `headers` and trailing metadata from
`trailers` once the terminal envelope arrives. Drop the reader to
cancel, or recover it with `into_body` for adapter-specific cleanup.

A server adapter validates the head with `streaming::Request::prepare`
and drives generated `dispatch` under the call deadline. The runtime
requires one complete request envelope followed by HTTP end-of-body.
A handler can use `ResponseWriter::start` to set leading metadata and
`send` to write and flush each item before producing the next.
Returning `EndStream` sends the final success or failure and trailers.
The handler's future can borrow its task-local state across these
writes.

| Server-streaming failure | Result and cleanup |
| --- | --- |
| Missing or extra request messages | The server sends a terminal `unimplemented` status. Dispose of any unread request framing. |
| An envelope claims compression under identity | The server reports terminal `internal`. The client reports an envelope failure when it receives such a frame. |
| A message crosses its wire or receive storage limit | The reader stops before assembling its payload. The server maps this to `resource_exhausted`. The adapter handles unread bytes or retires the stream. |
| A response message cannot fit in send scratch | The handler gets a local encode or storage error before starting that message. It may send a smaller message or return a terminal error. |
| The peer fails after producing messages | The client receives the available messages and then a remote error from `next`. Leading and terminal metadata remain accessible until the reader is dropped. |
| The peer disappears or a pending read or write is canceled | The adapter interrupts the I/O future and disposes of its exchange. Dropping the stream releases its borrowed scratch. Reuse depends on the adapter's HTTP framing state. |

## Client-streaming procedures

The server-streaming generation settings also enable client-streaming methods.
Supply a `RequestSource`
and `UploadBuffers` to a typed client method. The source produces one
owned message at a time. Returning `None` finishes the request HTTP
body. The send slice is reused for each message and then for decoding
the response terminal. The response message borrows the separate
receive slice for binary protobuf.

A `ClientStreamTransport` polls `RequestBody::send` alongside its
response-head reader. On early completion, drop the send future and
return the received response. `UploadReply::request` reports
`HalfClosed` or `PeerFinished`. The final `UploadResponse::complete`
reports the connection disposition chosen by the adapter. The reply
contains the peer's status or message and both sets of metadata.

A handler reads `RequestStream::next` and finishes using each borrowed
message before reading another. It can return a response before HTTP
end-of-body. The response head reports whether the request ended so
the adapter can retire the connection or complete its framing within
its cleanup limits. A successful upload response has one message
followed by a terminal envelope. A remote error can arrive directly
in the terminal.

| Client-streaming trigger | Result and cleanup |
| --- | --- |
| Source ends | The writer half-closes by completing HTTP framing. A complete response can leave a reusable connection. |
| Source returns a status | The call returns `CallError::Source`. The adapter disposes of the incomplete request. |
| The server replies early | The send future and its current message are dropped. An HTTP/1.1 adapter can retire the connection after delivering the reply. |
| An upload has a pending read or write when canceled | Drop the exchange to release its source and borrowed storage. The adapter retires or cleans up the affected transport. |
| A successful upload reply contains zero or multiple messages | The call returns `CallError::ResponseCount` and releases the response reader. |

## Bidirectional procedures

Select `Config::portable_bidirectional_feature("bidirectional")` or pass
`portable_bidirectional_feature=bidirectional` to the Connect plugin.
Forward that consumer feature to `connectrpc-portable/bidirectional`.
The generator emits `EchoBidirectionalClient`, `EchoBidirectionalServer`,
and an `EchoBidirectional` handler trait for a service named `Echo`.
The adapter owns HTTP framing and the application drives socket I/O.

Open a generated method to get a `Sender` and a `Receiver`. Opening sends
the request headers with the request body still open. Supply a send slice
and `buffa::SizeCache` to each `Sender::send` and a separate receive slice
to `Receiver::next`. You can drive the halves concurrently or alternate
sends with receives. `Sender::half_close` completes HTTP request framing
and leaves the response readable. `Receiver::receive_head` can wait for
leading metadata before reading a message. `next` reports the terminal
outcome after the final envelope and HTTP end-of-body.

On the server, implement `BodyRead` for the request half and
`ResponseTransport` for the response half. Pass both halves to the generated
`dispatch` method. The handler can poll `RequestStream::next` and
`ResponseWriter::send` independently and returns the `EndStream` metadata
and status. The adapter applies the request deadline and handles unread
request bytes if the response finishes early.

The client adapter's `ResetStream` implementation must wake the other
half and release unread or unsent data when the runtime cancels a stream.
It must tolerate a reset requested by each half. After a reset, the adapter
can keep unrelated streams and a healthy connection in use.

| Bidirectional failure | Result and cleanup |
| --- | --- |
| Outgoing message exceeds its wire or scratch limit | `Sender::send` returns a codec or capacity error before starting that message. Caller storage is reusable and another message can be sent. |
| Peer sends an oversized or malformed envelope, protobuf, or JSON | The receiver returns a framing, decode, or parse error. The client resets that stream and releases reply storage. A server can send a terminal status after a request error if its response writer is still usable. |
| Unsupported media or encoding | The server uses `RequestError::respond` to send the HTTP rejection. A client rejects an invalid response head and resets the exchange. |
| Request timeout or cancel | The adapter enforces the deadline. Dropping a pending client send or receive resets the stream immediately through the adapter and releases the pending operation's scratch borrow. |
| Connection loss or partial body | The adapter reports an I/O or truncation error. The failed half is closed. A dead connection requires a new connection. |
| Terminal envelope is missing, invalid, or followed by extra body bytes | The client receives `MissingEnd`, `EndStream`, or `AfterEnd` and resets that stream. |
| Complete terminal response with a peer error | `next` returns the remote status and retains the leading and terminal metadata. The adapter may reuse the connection after stream cleanup. |

## HTTP adapters

Add the adapter you need alongside `connectrpc-portable`. Both adapters carry
protobuf and ProtoJSON for Connect and support all four RPC shapes. Enable the
adapter's `unary` feature for bare-message calls. When using Git dependencies
from this repository, pin the runtime, the selected adapter, and
`connectrpc-build` to the same full commit SHA.

### HTTP/2

`connectrpc-portable-http2` uses `h2-net` 0.3.1. Run the socket driver and
RPC tasks on the same executor thread.

- Call `Dial::establish` with an absolute deadline and a
  future that yields a `Connected` socket. Give the returned dial to the
  generated client and poll the returned driver alongside its calls.
  For HTTPS, supply an HTTPS authority and a socket whose TLS handshake
  and certificate verification are complete. Negotiate `h2` with ALPN
  and implement `Socket::poll_flush` for buffered TLS writes.
- Pass the accepted server socket to `Driver::server` and drive it
  alongside the endpoint. Use `accept_unary()` and its dispatch callback for
  unary calls. Pass exchanges from `accept_streaming()` to generated
  server-streaming or client-streaming dispatch. For bidirectional calls,
  `accept()` returns the request head and two independent stream halves.
- Use `Driver::run_with_keepalive` or `Driver::run_with_keepalive_until_shutdown`
  to probe a connection with a caller-provided clock. Set a positive interval
  and timeout with `Keepalive::new`. The interval starts after setup and after
  each successful probe. Each timeout covers queueing through flush and a
  matching ACK. Expiry returns `DriverError::KeepaliveTimeout` and disconnects
  the endpoint. Local shutdown and peer GOAWAY stop probing.
- Use `Pool<N>` for up to `N` connections to one
  scheme and authority. Reserve a slot before dialing to count connections
  still in setup. With the `auto-reconnect` feature, an `AutoPool` can make one
  bounded setup attempt on demand when no ready connection is available.
  Choose whether the triggering call waits for the attempt or signals
  `run_reconnect` and returns immediately.

For a custom driver, create a dial with `Dial::new(authority)` for cleartext
or `Dial::with_authority` for an explicit scheme. Clone its endpoint.
Register the driver waker with `watch_driver`, feed reads to `input`, and
pass pending output to the socket through `output`. Keep driving I/O while
an RPC is pending. After `shutdown`, drain until `is_done`. On socket EOF or
an I/O error, call `disconnected` to wake pending calls.

Each connection has two stream slots, a 65,535-byte receive window per stream,
a 131,070-byte receive window for the connection, and a 4,096-byte configured
output limit. Receive credit is released when the application consumes DATA.
A complete response can arrive before request half-close. Canceling a stream
resets that stream and releases its storage so the other stream can progress.

### Native gRPC over HTTP/2

Enable the HTTP/2 adapter's `grpc` feature for native protobuf gRPC.
Use `GrpcDial::new(authority)` as the generated client's cleartext transport
and drive its endpoint with a custom driver. Accept server calls with
`accept_grpc()`. With the `unary` feature, use `dispatch_unary` to read one
framed request and pass it to the generated server's `dispatch_prepared`
method. A successful unary reply contains one message, which may encode to
zero bytes. For streaming calls, prepare the exchange with `request(&limits)`.
Pass `into_streaming()` to generated server-streaming or client-streaming
dispatch, or pass `into_bodies()` to bidirectional dispatch.

The server's `ResponseWriter::start` sends leading metadata. Return an
`EndStream` to send status and terminal metadata in HTTP/2 trailers. The
adapter can also finish an error in the initial headers while the request
body is still open. The caller reads the final status through `next` and
terminal metadata through `trailers`. The adapter encodes typed status details
as `google.rpc.Status` and reads them back within the error and header limits.
An explicit `grpc-status-details-bin` value takes precedence during encoding
and remains available as binary trailing metadata after decoding.

### HTTP/1.1 unary

Use `connectrpc_portable_http1::Client` as the transport in the generated
unary client. Supply connected read and
write halves, an authority, header scratch, and a `Timer`. The adapter sends
a fixed-length POST and applies the same absolute deadline to its request
and response I/O.

Use `unary::Client::call_get` with a generated unary descriptor whose
idempotency level is `NO_SIDE_EFFECTS`. Supply `GetLimits` to bound the request
target and decoded message. On the server, `accept_unary_with_get` accepts both
HTTP methods and uses caller-provided scratch for the query message. Use
Buffa's `MapRepr::BTreeMap` for map fields that affect the cache key. Set
`cache-control`, `etag`, or other cache metadata in the handler's response.

On the server, call `accept_unary` with the socket halves, header scratch,
limits, and an async dispatch callback. The callback receives the prepared
Connect request or rejection, and borrows the body reader. For a valid
request, call `request.read(input, receive_scratch).await` before invoking
generated `dispatch` with that body and your reply storage. A rejection
can produce its reply with `error.reply(limits, send_scratch)`. Drive the
callback and exchange under the server's deadlines. The adapter writes
the returned reply with a fixed content length.

Call `exchange.retire(shutdown_write, discard_limit)` under a short
cleanup deadline. Use a fresh connection for the next call.

### HTTP/1.1 server streaming

Use the same one-shot HTTP/1.1 client in a generated server-streaming client.
The adapter sends one request envelope with a fixed content length. The
response arrives in HTTP chunks. Read items with the generated stream's
`next` method and obtain trailing metadata from `trailers` after the terminal
envelope. Drop the stream to release the response reader and its socket
writer. Supply owned socket halves when dropping them should close the
connection.

Read through the terminal result even when the application expects exactly
one message. A Connect END_STREAM payload of `{}` completes the call with
empty application metadata. The hosted client's `message().await?` returns
`None` at that point, and `trailers()` may still be `None`. The portable
client's `next` also returns `Ok(None)`. A terminal error can arrive after
the last message.

Record the operation alongside the error. Both portable unary and streaming
call errors expose `body_error()`. For HTTP/1.1 the nested I/O variant
retains the error supplied by the socket or TLS reader.

```rust,ignore
use connectrpc_portable::transport::{BodyError, TransportError};

let mut replies = client.watch(&request, options, send, cache).await.map_err(|err| {
    record_call_error("open watch", &err);
    err
})?;
while let Some(reply) = replies.next(receive).await.map_err(|err| {
    record_call_error("read watch response", &err);
    match err.body_error() {
        Some(BodyError::Limit(limit)) => record_response_limit(*limit),
        Some(BodyError::OutputTooSmall(size)) => record_scratch_capacity(*size),
        Some(BodyError::Transport(TransportError::Io(
            connectrpc_portable_http1::Error::Io(cause),
        ))) => record_io_error(cause),
        _ => {}
    }
    err
})? {
    consume(reply);
}
```

For generated server dispatch, call `accept` and pass the returned exchange
as `&mut exchange`. The adapter flushes each response envelope as the
handler produces it. Apply the server's deadlines and retire the exchange
with the same cleanup used for unary calls.

Give each concurrent worker a socket and its own reusable storage. For
example, run two instances of this worker on the caller's executor, sharing
a listener that supports concurrent accepts. One worker can then accept a
new socket while the other drains its previous connection. The listener,
deadline, and socket shutdown helpers below belong to the application.

```rust,ignore
loop {
    let (reader, writer) = listener.accept_halves().await?;
    let (request, mut exchange) =
        connectrpc_portable_http1::accept(reader, writer, &mut storage.head, limits).await?;
    match request {
        Ok(request) => {
            let buffers = ServerBuffers {
                receive: &mut storage.receive,
                send: &mut storage.send,
                size_cache: &mut storage.cache,
            };
            server.dispatch(&request, &mut exchange, buffers).await?;
        }
        Err(rejection) => rejection.respond(&mut exchange, limits).await?,
    }
    cleanup_deadline(exchange.retire(shutdown_write, discard_limit)).await??;
}
```

Apply the worker's call deadline around accept and dispatch. A worker with a
small task stack can use `Box::pin(server.dispatch(...)).await` when its
executor and allocator make heap storage preferable.

### HTTP/1.1 client streaming

Use the one-shot HTTP/1.1 client as the transport in a generated
client-streaming client and supply a request source. The adapter writes
chunked request envelopes while reading the response head. When a final
response arrives before HTTP request EOF, it stops polling the source and
reads the response. The result reports `PeerFinished` for early completion
or `HalfClosed` if the source completed the request. The connection is
retired in either case.

On the server, call `accept` and pass `&mut exchange` to generated
client-streaming dispatch. The handler can send its single success reply
or error before reading the entire upload. Apply the caller's deadline and
use `retire` to half-close and drain a bounded amount of unread data.
The bidirectional path below reads through request EOF before its first
response message.

### HTTP/1.1 half-duplex

Select the generated bidirectional feature. The adapter uses HTTP/1.1 with
one connection per call. The application supplies connected I/O.

Pass connected `embedded_io_async::Read` and `Write` halves, the Host authority,
a mutable header scratch slice and a `connectrpc_portable_http1::Timer` to the
client. The timer computes one absolute deadline when the call opens and
applies it to the request head, body writes and response reads. For a service
named `Echo` with a bidirectional method named `Talk`, the call looks like this.

```rust,ignore
let transport = connectrpc_portable_http1::Client::new(
    authority, reader, writer, &mut header_scratch, timer,
);
let client = EchoBidirectionalClient(connectrpc_portable::streaming::Client::new(
    transport, limits,
));
let (mut tx, mut rx) = client.talk(options).await?;
tx.send(&message, &mut send_scratch, &mut size_cache).await?;
tx.half_close().await?;
while let Some(reply) = rx.next(&mut receive_scratch).await? {
    consume(reply);
}
```

Each send flushes one envelope. Half-close writes the HTTP zero chunk and
keeps the TCP writer alive while the client reads replies and the Connect
terminal. To observe an early rejection during a blocked upload, poll the
receiver concurrently. Read the remote status from the receiver. Dropping an
unfinished call retires the connection.

On the server, run `connectrpc_portable_http1::accept(reader, writer, scratch,
&limits)` under a header deadline. It returns the prepared request or a
Connect rejection, plus the exchange. Obtain `(mut input, mut output)` from
`exchange.bodies()`. Pass `(&mut input, &mut output)` and `ServerBuffers` to
the generated server's `dispatch`, or call `rejection.respond(&mut output,
&limits)`. Bound dispatch by the earlier of the request timeout and your local
deadline. Consume requests incrementally until `next()` returns `None` before
sending a response message or a successful terminal. A handler may return an
error terminal during an open upload.

The parser accepts up to 64 HTTP fields before the configured Connect header
limits apply. Reserve space in server header scratch beyond the parsed head
for chunk decoding. Client read-ahead is 256 bytes and server response staging
is 512 bytes. Neither endpoint queues messages. After dispatch, call
`exchange.retire(shutdown_write, discard_limit)` under a short cleanup
deadline. It half-closes the socket, drains at most the supplied number of
additional network bytes and returns `ConnectionDisposition::Retired`. Open a
fresh connection for the next call.

Run the adapter checks from the fork root.

```sh
cargo test --locked --manifest-path connectrpc-portable-http1/Cargo.toml
cargo check --locked --manifest-path connectrpc-portable-http1/Cargo.toml --target thumbv8m.main-none-eabihf
```

The cleartext HTTP/1.1 half-duplex profile passed 25 client cases and 24 server
cases with the v1.0.5 conformance runner. The cleartext HTTP/2 profile covered
a reply arriving before request half-close.

## gRPC-Web

Enable `grpc-web` in the portable HTTP adapter. `GrpcWebClient` uses a
caller-supplied HTTP/1.1 socket and timer, and `GrpcWebDial` uses a caller-driven
cleartext HTTP/2 endpoint. Both plug into the generated client types.

On the server, use `accept_grpc_web` and validate the request before dispatch.
Pass the prepared request and HTTP bodies to unary dispatch, or combine the
bodies with `grpc_web::Exchange` for generated streaming dispatch. For
bidirectional dispatch, pass the request reader and `grpc_web::Response`
separately. Half-close HTTP/1.1 bidirectional uploads before consuming
successful replies. HTTP/2 supports half-duplex and full-duplex calls.

Use separate request and response payload bounds as for Connect. Binary
gRPC-Web defaults to identity encoding and completes each response with a body
trailer carrying gRPC status and application metadata. Clients also accept
status fields in the response headers when the response body is empty.

Enable the portable runtime's `json` feature and generate the consumer's
ProtoJSON codecs to use `application/grpc-web+json`. Select the codec through
the generated client's call options. A Protobuf-only server rejects JSON
media at request negotiation.

## Portable message compression

Configure an endpoint with `connectrpc_portable::compression::CompressionConfig` to
register application codecs. Providers write into bounded slices and must bound
their internal working storage. Register codecs in advertised preference order,
and use `set_request_encoding` to select the outgoing client coding. Configure
the client with `with_compression` and prepare server calls with the
compression-aware adapter entry points. The existing generated RPC methods
accept both configured and identity clients.

Compression applies to Connect POST bodies and to individual Connect, native
gRPC, and binary gRPC-Web messages. The default compression threshold is 1,024
encoded bytes. Compressed input and output have independent request and response
wire budgets of 8 KiB by default. The regular limits still apply to decoded
messages and status bodies. Endpoints without compression use identity.

Enable the `gzip` feature to register the portable `GzipProvider`. It uses
pure Rust DEFLATE and checks each gzip member before delivering the result.

Enable `zstd` to register a `ZstdProvider::new(max_window_bytes)`. Set the
window for the smallest workspace the peers can agree to use, and budget for
both a decode window and the codec's block workspace. A frame that declares a
larger window is rejected before the decoder allocates it.
