# zig-grpc

gRPC for Zig, built on [zig-http2](https://github.com/dnsoa/zig-http2). The core is bytes-in / bytes-out
(HTTP/2 + gRPC framing); message encode/decode plugs in through a comptime
contract, so any protobuf library (or hand-rolled struct) works without the
runtime taking a dependency on one.

**v1 ships the client.** Unary, server-streaming, client-streaming, and
bidirectional streaming all work against a real grpc-go server
(see [Go interop](#go-interop)). The server side is scaffolded (shared types +
method registry); the connection-serving path is later work.

- Zig 0.17.1 (`std.Io` model)
- Single dependency: [`zig_http2`](https://github.com/dnsoa/zig-http2), v0.5.2, pinned by tag + hash in `build.zig.zon`
- Plaintext h2c only (TLS is the caller's job — wrap your own reader/writer)

## Install

Fetch `zig-grpc` into `build.zig.zon`:

```sh
zig fetch --save https://github.com/dnsoa/zig-grpc/archive/refs/tags/v0.3.1.tar.gz
```

Then wire the `zig_grpc` module in `build.zig`:

```zig
const grpc_dep = b.dependency("zig_grpc", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("zig_grpc", grpc_dep.module("zig_grpc"));
```

## Quickstart

```zig
const std = @import("std");
const grpc = @import("zig_grpc");

// Your message: anything with `encode(self, gpa) ![]u8` + `decode(arena, bytes) !T`
// or zig-protobuf's `Io` signatures (`encode(self, *std.Io.Writer, gpa)` /
// `decode(*std.Io.Reader, arena)`). Types without built-in decls can override
// `encode_req`/`decode_res` on `grpc.Method`.
const HelloMsg = struct {
    message: []const u8 = "",

    pub fn encode(self: HelloMsg, gpa: std.mem.Allocator) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(gpa);
        if (self.message.len > 0) {
            try out.append(gpa, 0x0a); // field 1, wire type 2 (LEN)
            try appendVarint(&out, gpa, self.message.len);
            try out.appendSlice(gpa, self.message);
        }
        return out.toOwnedSlice(gpa);
    }

    pub fn decode(arena: std.mem.Allocator, bytes: []const u8) !HelloMsg {
        var msg: HelloMsg = .{};
        var i: usize = 0;
        while (i < bytes.len) {
            const tag = try readVarint(bytes, &i);
            const field = tag >> 3;
            switch (@as(u3, @truncate(tag))) {
                2 => {
                    const len = try readVarint(bytes, &i);
                    if (len > bytes.len - i) return error.Malformed;
                    if (field == 1) msg.message = try arena.dupe(u8, bytes[i..][0..len]);
                    i += len;
                },
                0 => _ = try readVarint(bytes, &i),
                5 => {
                    if (bytes.len - i < 4) return error.Malformed;
                    i += 4;
                },
                1 => {
                    if (bytes.len - i < 8) return error.Malformed;
                    i += 8;
                },
                else => return error.Malformed,
            }
        }
        return msg;
    }
};

const SayHello = grpc.Method(HelloMsg, HelloMsg){ .path = "/grpc.examples.echo.Echo/UnaryEcho" };

pub fn main(init: std.process.Init) !void {
    var chan: grpc.Channel = undefined;
    try chan.connectTcp(init.io, init.gpa, "127.0.0.1", 50051, .{});
    defer chan.deinit();

    var arena_state = std.heap.ArenaAllocator.init(init.gpa);
    defer arena_state.deinit();

    const reply = try chan.unary(SayHello, arena_state.allocator(), .{ .message = "hi" }, .{});
    std.debug.print("{s}\n", .{reply.message});
}
```

`appendVarint` / `readVarint` are the usual LEB128 helpers — see
[src/interop.zig](src/interop.zig) for a complete, copy-pasteable version.

## The four RPC modes

A `grpc.Method(Req, Res)` value ties a `"/pkg.Service/Method"` path to a codec.
`Channel.start(M, opts)` returns a typed `Call(M)`:

```zig
var call = try chan.start(SomeBidi, .{});
defer call.deinit();
try call.send(.{ ... });          // send a request message
const reply = (try call.recv(arena)).?;  // receive a response message
try call.closeSend();             // half-close the request side
while (try call.recv(arena)) |r| { ... } // drain server-stream / bidi
const status = try call.finish(); // final gRPC Status (await trailers)
```

> **Ownership:** `call.finish()` returns a `Status` whose `message` (like
> `call.header()` and `call.trailers()`) points into `call`'s internal arena and
> is freed by `call.deinit()`. If you need the `Status` to outlive the call
> (for example, returning it from a helper with `defer call.deinit()`), use
> `try call.finishInto(arena)` instead.

- **Unary:** `chan.unary(M, arena, req, opts)` (or non-blocking `chan.tryUnary(...)`
  for channel pools) does send → half-close → receive one → status check in one
  call. On a non-OK status it returns `error.RpcFailed` and, if `opts.status_out`
  is set, writes the `Status` there.
- **Server / client / bidi streaming:** use `start` (or non-blocking `tryStart`)
  + `send` / `recv` / `closeSend` / `finish`. `recv` returns `null` once the
  server has finished.

`CallOptions` carries request `metadata`, an optional `timeout_ns` (sent as
`grpc-timeout`, enforced by the **server**), an optional RFC 9218 `priority`
(`grpc.StreamPriority`), and the optional `status_out` pointer for `unary`/`tryUnary`.

## Threading model & v1 limits

- One **sender** thread and one **receiver** thread per call (inherited from
  `h2.Stream`). `deinit` must not race a concurrent `send`/`recv`, and every
  `Call`/`RawCall` must be `deinit`'d before its owning `Channel.deinit()`.
- `call.cancel()` and `chan.cancelStream(call.streamId())` are thread-safe and
  interrupt a `recv` blocked on another thread (sending `RST_STREAM(CANCEL)` and
  waking the local read). When a worker thread owns `Call` with `defer call.deinit()`,
  prefer passing the copied `u31` `streamId()` to `chan.cancelStream(sid)` from
  watchdog/shutdown threads so cancellation never races `call.deinit()` or
  `zig-http2` stream pooling.
- **Compression:** identity only (`grpc-encoding: identity`); a compressed
  message surfaces as an error.
- **Channel lifecycle & pooling primitives:** a `Channel` wraps one HTTP/2
  connection and exposes `isDead()`, `isDraining()`, `canOpenStream()`,
  `activeStreams()`, `availableStreams()`, `goAway()`, `startDrain()`,
  `setKeepalive()`, and `waitPeerSettings()` for callers building multi-channel
  pools or health supervisors.
- **TLS & custom transports:** not built in. `Channel.init` takes any
  `*std.Io.Reader` / `*std.Io.Writer` with a non-empty `opts.authority`. For C
  TLS shims backed by external `poll()` loops (OpenSSL/BoringSSL/mbedTLS), wire
  `grpc.ReadDeadline` into `opts.h2.read_deadline` so `Channel.deinit()`,
  `frame_read_timeout_ms`, and keepalive `PING`s can arm read deadlines and wake
  in-flight reads; for custom blocking readers without `std.Io` cancellation or
  `read_deadline.wake_read`, close the transport around `Channel.deinit()`. For
  TCP sockets, enable `TCP_NODELAY` on your socket (`connectTcp` does this
  best-effort by default via `Options.tcp_nodelay` on POSIX targets).

## Go interop

`testdata/go-server` is a plaintext (h2c) grpc-go server implementing the
standard Echo service on `127.0.0.1:50099`. The `interop` client
(`zig build interop`) runs unary + the three streaming modes + an unknown-method
Trailers-Only case against it.

```sh
./scripts/interop.sh   # needs a local Go toolchain
```

On success it prints `PASS:` lines for each scenario, then `INTEROP OK`.

## Layout

- `src/status.zig` — gRPC status codes + HTTP/h2/RST mappings + `grpc-message` decoding
- `src/metadata.zig` — metadata, `-bin` base64, `grpc-timeout` encoding
- `src/frame.zig` — length-prefixed message framing + cross-DATA reassembly
- `src/codec.zig` — the comptime `Method` contract
- `src/channel.zig` — `Channel` (one h2 connection) + `connectTcp`
- `src/call.zig` — `RawCall` (byte-level gRPC state machine) + typed `Call(M)`
- `src/server.zig` — server-side shapes (`ServerCall`, `HandlerFn`, `Registry`)
- `src/interop.zig` — the grpc-go interop client
