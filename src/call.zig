//! Per-call state. RawCall drives one h2 stream through the gRPC call
//! lifecycle; Call(M) is the typed wrapper on top.

const std = @import("std");
const h2 = @import("zig_http2");
const status_mod = @import("status.zig");
const metadata_mod = @import("metadata.zig");
const frame = @import("frame.zig");
const channel_mod = @import("channel.zig");
const Io = std.Io;

const testing = std.testing;
const testutil = @import("testutil.zig");

pub const Status = status_mod.Status;
pub const Metadata = metadata_mod.Metadata;

pub const CallOptions = struct {
    metadata: []const Metadata.Entry = &.{},
    /// Encoded as `grpc-timeout`; enforced by the SERVER. v1 has no local
    /// deadline timer — to abort a blocked recv early, call `cancel()` (or
    /// `Channel.cancelStream(call.streamId())`) from another thread.
    timeout_ns: ?u64 = null,
    /// Optional RFC 9218 Extensible Priority (`u=0..7`, `incremental`) passed
    /// to `zig-http2` when opening the stream (ignored if `metadata` already sets `priority`).
    priority: ?h2.StreamPriority = null,
    /// For `Channel.unary` / `Channel.tryUnary` only: receives the call's final Status — on success,
    /// on a non-OK status, on a transport failure that never produced one
    /// (mapped via `status.codeFromTransportError`), and on local codec
    /// encode/decode failures (mapped to `.internal`, or `.resource_exhausted`
    /// on `OutOfMemory`). The message is duped into the arena passed to `unary`.
    status_out: ?*Status = null,
};

const direct_alloc_cap: usize = 64 * 1024;

pub const RawCall = struct {
    chan: *channel_mod.Channel,
    stream: *h2.Stream,
    stream_id: u31,
    /// Owns response headers/trailers/status message until `deinit`.
    arena_state: std.heap.ArenaAllocator,
    /// Scratch for ONE inbound header/control event, reused across `step()` calls:
    /// `readEvent` decodes initial/trailing HEADERS here, and `onHeaders` copies
    /// kept metadata/status into `arena_state` before `step()` returns.
    /// Inbound DATA frames bypass `ev_arena` completely via `Stream.readBody`.
    ev_arena: std.heap.ArenaAllocator,
    state: State = .awaiting_headers,
    resp_headers: ?Metadata = null,
    resp_trailers: Metadata = .{},
    stat: ?Status = null,
    send_closed: bool = false,
    /// Serializes the receive path. `recvMessage`, `header` and `finish` all
    /// drive `step()`/`readBody`, which mutate `state`/`stat`/`resp_headers`/`arena_state`
    /// with no other protection. `cancel()` stays outside and cancels by
    /// immutable `stream_id` via `Client.cancelStream`, so it can safely break a
    /// receiver out of a blocking read without racing stream pooling.
    recv_mu: Io.Mutex = .init,
    /// Set once the response-head phase has a verdict — initial HEADERS
    /// decoded, or the stream ended some other way. Lets `header()` answer
    /// without taking `recv_mu`; see the fast path there.
    head_settled: std.atomic.Value(bool) = .init(false),
    /// Waited on by a `header()` that found another thread already driving the
    /// receive path. It must NOT wait on `recv_mu`: a receiver keeps that lock
    /// across a blocking read, so once it has consumed the HEADERS it goes
    /// straight back to waiting for the next message, still holding it —
    /// and `header()` would be stuck behind a value that already arrived.
    head_mu: Io.Mutex = .init,
    head_cond: Io.Condition = .init,

    const State = enum { awaiting_headers, open, done };

    pub fn init(chan: *channel_mod.Channel, stream: *h2.Stream) RawCall {
        // Paired with the decrement in `deinit`; `Channel.deinit` refuses to run
        // while any call is outstanding, because it frees the streams they hold.
        _ = chan.live_calls.fetchAdd(1, .monotonic);
        return .{
            .chan = chan,
            .stream = stream,
            .stream_id = stream.id,
            .arena_state = std.heap.ArenaAllocator.init(chan.gpa),
            .ev_arena = std.heap.ArenaAllocator.init(chan.gpa),
        };
    }

    /// Returns the HTTP/2 stream ID (`1, 3, 5, ...`). Safe to copy and pass to
    /// `Channel.cancelStream(sid)` from a watchdog or shutdown thread.
    pub fn streamId(self: *const RawCall) u31 {
        return self.stream_id;
    }

    /// Emits an RFC 9218 `PRIORITY_UPDATE` frame for this call and updates the
    /// local outbound `DATA` scheduler.
    pub fn setPriority(self: *RawCall, prio: h2.StreamPriority) !void {
        try self.chan.h2c.sendPriorityUpdate(self.stream_id, prio);
    }

    /// Frames `msg` (5-byte prefix) and sends it as flow-controlled DATA via
    /// scatter-gather `sendVec` (no intermediate heap copy). Blocks while the
    /// send window is empty. One sender thread per call.
    pub fn sendMessage(self: *RawCall, msg: []const u8) !void {
        return self.sendFramed(msg, false);
    }

    /// Frames `msg` and sends it with optional `END_STREAM` coalesced onto the
    /// final DATA frame. Used by `sendMessage` (`end_stream = false`) and
    /// `Channel.unary` (`end_stream = true`).
    pub fn sendFramed(self: *RawCall, msg: []const u8, end_stream: bool) !void {
        if (self.send_closed) return error.StreamClosed;
        if (msg.len > self.chan.opts.max_send_message_size) return error.MessageTooLarge;
        const prefix = frame.encodePrefix(@intCast(msg.len));
        const slices = [_][]const u8{ &prefix, msg };
        try self.stream.sendVec(&slices, end_stream);
        if (end_stream) self.send_closed = true;
    }

    /// Half-closes the request direction (empty DATA + END_STREAM).
    pub fn closeSend(self: *RawCall) !void {
        if (self.send_closed) return;
        try self.stream.send("", true);
        self.send_closed = true; // 置位在 send 之后：失败则可重试（否则 server 永远等不到 END_STREAM）
    }

    /// Tells the server to cancel (`RST_STREAM(CANCEL)`) via `Client.cancelStream(sid)`.
    /// Safe to call from a thread other than the receiver (and immune to `*h2.Stream`
    /// pool reuse): wakes a blocked `recvMessage`/`header`, which returns promptly
    /// with a `cancelled` status. For worker-owned calls with `defer call.deinit()`,
    /// callers on other threads should prefer `chan.cancelStream(sid)` with a copied
    /// `streamId()` so `RawCall` itself need not stay alive across the cancel.
    pub fn cancel(self: *RawCall) void {
        self.chan.h2c.cancelStream(self.stream_id) catch {};
    }

    /// Releases the call. Must not race a concurrent sendMessage/recvMessage,
    /// and must happen before the owning `Channel` is deinit'd — the channel
    /// frees the underlying h2 stream.
    pub fn deinit(self: *RawCall) void {
        self.stream.close();
        self.arena_state.deinit();
        self.ev_arena.deinit();
        _ = self.chan.live_calls.fetchSub(1, .release);
    }

    /// Unlocks `recv_mu` and, if the response-head phase is still undecided
    /// (e.g. an unclassified error such as OOM aborted `step()` while `state`
    /// remained `.awaiting_headers`), wakes any `header()` waiters AFTER the
    /// mutex is free so one can take over instead of hanging forever.
    fn releaseRecvMu(self: *RawCall) void {
        self.recv_mu.unlock(self.chan.io);
        if (!self.head_settled.load(.acquire)) self.wakeHeadWaiters();
    }

    /// Reads the next response message into `arena`. Returns null once the
    /// server has finished (trailers received) — then `finish()` has the
    /// status. Transport faults are Zig errors; `stat` still carries the
    /// mapped gRPC status afterwards.
    ///
    /// Serialized against `header()`/`finish()` via `recv_mu`, so calling them
    /// from different threads is safe; it is still one *logical* receiver
    /// (whoever gets the lock consumes the next event).
    pub fn recvMessage(self: *RawCall, arena: std.mem.Allocator) !?[]u8 {
        self.recv_mu.lockUncancelable(self.chan.io);
        defer self.releaseRecvMu();
        return self.recvNextLocked(arena);
    }

    /// `recv_mu` held. Reads the next message directly from `Stream.readBody` into
    /// `arena` (or discards payload bytes on the stack when `arena == null` for `finish()`).
    fn recvNextLocked(self: *RawCall, arena: ?std.mem.Allocator) !?[]u8 {
        while (self.state == .awaiting_headers) {
            try self.step();
        }
        if (self.state == .done) return null;

        var prefix: [frame.prefix_len]u8 = undefined;
        var p_got: usize = 0;
        while (p_got < prefix.len) {
            const n = self.stream.readBody(prefix[p_got..]) catch |e| {
                return self.handleBodyReadError(e);
            };
            if (n == 0) {
                try self.consumePostBodyEvent(p_got > 0);
                return null;
            }
            p_got += n;
        }

        const msg_len = frame.decodePrefix(prefix, self.chan.opts.max_recv_message_size) catch |e| {
            if (self.stat == null) self.stat = switch (e) {
                error.MessageTooLarge => .{ .code = .resource_exhausted, .message = "message exceeds max_recv_message_size" },
                error.CompressedUnsupported => .{ .code = .internal, .message = "compressed message but compression is unsupported" },
                error.MalformedFrame => .{ .code = .internal, .message = "malformed message frame" },
            };
            self.abandon();
            return e;
        };

        const dst_arena = arena orelse {
            var rem = msg_len;
            var discard: [16 * 1024]u8 = undefined;
            while (rem > 0) {
                const want = @min(rem, discard.len);
                const n = self.stream.readBody(discard[0..want]) catch |e| {
                    return self.handleBodyReadError(e);
                };
                if (n == 0) {
                    try self.consumePostBodyEvent(true);
                    return null;
                }
                rem -= n;
            }
            return &.{};
        };

        if (msg_len == 0) return &.{};
        if (msg_len <= direct_alloc_cap) {
            const out = dst_arena.alloc(u8, msg_len) catch |e| return self.failOom(e);
            errdefer dst_arena.free(out);
            var got: usize = 0;
            while (got < msg_len) {
                const n = self.stream.readBody(out[got..]) catch |e| {
                    const res = try self.handleBodyReadError(e);
                    dst_arena.free(out);
                    return res;
                };
                if (n == 0) {
                    try self.consumePostBodyEvent(true);
                    dst_arena.free(out);
                    return null;
                }
                got += n;
            }
            return out;
        }

        // Grow in <=64 KiB chunks as flow-controlled DATA actually arrives so a
        // huge declared frame prefix cannot trigger megabyte upfront allocation.
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(dst_arena);
        while (out.items.len < msg_len) {
            const rem = msg_len - out.items.len;
            const chunk_cap = @min(rem, direct_alloc_cap);
            out.ensureUnusedCapacity(dst_arena, chunk_cap) catch |e| return self.failOom(e);
            const dst = out.unusedCapacitySlice()[0..chunk_cap];
            const n = self.stream.readBody(dst) catch |e| {
                const res = try self.handleBodyReadError(e);
                out.deinit(dst_arena);
                return res;
            };
            if (n == 0) {
                try self.consumePostBodyEvent(true);
                out.deinit(dst_arena);
                return null;
            }
            out.items.len += n;
        }
        return out.toOwnedSlice(dst_arena) catch |e| return self.failOom(e);
    }

    fn handleBodyReadError(self: *RawCall, err: anyerror) !?[]u8 {
        switch (err) {
            error.HeadersPending, error.StreamReset, error.GoingAway => {
                try self.step();
                return null;
            },
            error.StreamCancelled => {
                if (self.stat == null) self.stat = .{ .code = .cancelled, .message = "cancelled" };
                self.state = .done;
                return null;
            },
            error.ConnectionClosed => {
                if (self.stat == null) self.stat = .{ .code = .unavailable, .message = "connection closed" };
                self.state = .done;
                return err;
            },
            else => return err,
        }
    }

    fn consumePostBodyEvent(self: *RawCall, has_partial: bool) !void {
        const had_stat = self.stat != null;
        self.step() catch |e| {
            if (has_partial and e == error.OutOfMemory) return self.failOom(e);
            return e;
        };
        if (has_partial and !had_stat) {
            if (self.stat == null or self.stat.?.isOk() or
                std.mem.eql(u8, self.stat.?.message, "stream ended without trailers"))
            {
                self.stat = .{ .code = .internal, .message = "stream ended mid-message" };
            }
        }
    }

    /// Blocks until the response HEADERS arrive; empty for Trailers-Only.
    /// The returned Metadata is owned by the call (valid until deinit).
    /// Safe to call from a thread other than the one in `recvMessage`.
    pub fn header(self: *RawCall) !Metadata {
        while (true) {
            // Already settled: `resp_headers` is frozen (later HEADERS land in
            // `resp_trailers`), so answer without touching a lock.
            if (self.head_settled.load(.acquire)) return self.resp_headers orelse .{};

            // Nobody is driving the receive path — drive it ourselves, far
            // enough to get the head phase decided.
            if (self.recv_mu.tryLock()) {
                defer self.releaseRecvMu();
                return self.driveHeadersLocked();
            }

            // Someone else is driving. Wait for the head phase to be *decided*
            // (or for the driver to bail out), re-checking `tryLock()` under
            // `head_mu` so an exit between the outer `tryLock()` and acquiring
            // `head_mu` cannot lose its wakeup.
            self.head_mu.lockUncancelable(self.chan.io);
            if (!self.head_settled.load(.acquire)) {
                if (self.recv_mu.tryLock()) {
                    self.head_mu.unlock(self.chan.io);
                    defer self.releaseRecvMu();
                    return self.driveHeadersLocked();
                }
                self.head_cond.waitUncancelable(self.chan.io, &self.head_mu);
            }
            self.head_mu.unlock(self.chan.io);
            // Loop: either it settled, or the driver bailed and we take over.
        }
    }

    /// `recv_mu` held. Steps until initial response HEADERS arrive or the call
    /// leaves `.awaiting_headers`.
    fn driveHeadersLocked(self: *RawCall) !Metadata {
        while (self.resp_headers == null and self.state == .awaiting_headers) try self.step();
        return self.resp_headers orelse .{};
    }

    /// Wakes threads parked in `header()`. Takes `head_mu` so a wakeup cannot
    /// slip between a waiter's `head_settled` re-check and its `wait`.
    fn wakeHeadWaiters(self: *RawCall) void {
        self.head_mu.lockUncancelable(self.chan.io);
        self.head_cond.broadcast(self.chan.io);
        self.head_mu.unlock(self.chan.io);
    }

    /// Drains any remaining messages, then returns the final status. Intended
    /// after recvMessage returned null (for streams) or directly (unary
    /// convenience). NOTE: blocks until the server ends the stream.
    ///
    /// Ownership: the returned `Status.message` points into this call's
    /// internal arena and is **invalidated by `deinit()`**. If the `Status`
    /// must outlive the call (e.g. returned from a function that `defer`s
    /// `call.deinit()`), use `finishInto(arena)` or dupe `status.message`.
    pub fn finish(self: *RawCall) !Status {
        self.recv_mu.lockUncancelable(self.chan.io);
        defer self.releaseRecvMu();
        while (self.state != .done) {
            _ = self.recvNextLocked(null) catch |e| {
                if (self.stat == null) {
                    self.stat = .{
                        .code = status_mod.codeFromTransportError(e),
                        .message = @errorName(e),
                    };
                }
                if (self.state != .done) {
                    self.abandon();
                    if (!self.head_settled.swap(true, .release)) self.wakeHeadWaiters();
                }
                break;
            };
        }
        return self.stat orelse .{ .code = .internal, .message = "call ended without status" };
    }

    /// Like `finish()`, but dupes any non-empty `Status.message` into `arena`
    /// so the returned `Status` remains valid after `deinit()`.
    pub fn finishInto(self: *RawCall, arena: std.mem.Allocator) !Status {
        const st = try self.finish();
        return .{
            .code = st.code,
            .message = if (st.message.len == 0) "" else try arena.dupe(u8, st.message),
        };
    }

    /// Trailer metadata (excluding grpc-status/grpc-message); valid after
    /// finish()/recvMessage()==null, owned by the call until deinit.
    pub fn trailers(self: *const RawCall) Metadata {
        return self.resp_trailers;
    }

    /// Consumes one h2 event and advances the call state machine. `recv_mu` held.
    fn step(self: *RawCall) !void {
        // Publish the head-phase verdict on every exit path (including the
        // error ones). Release pairs with header()'s acquire, so a reader that
        // sees the flag also sees the `resp_headers`/`state` writes behind it.
        // `swap` so the wakeup fires once, on the transition — broadcasting on
        // every later event would be pure overhead on the hot path.
        defer if (self.state != .awaiting_headers and !self.head_settled.swap(true, .release)) self.wakeHeadWaiters();
        // Reuse the per-call scratch. Safe because nothing from the previous
        // event outlives its `step()`: onHeaders dupes into `arena_state` and
        // the DATA arm copies into the assembler before returning.
        _ = self.ev_arena.reset(.retain_capacity);
        const ev = self.stream.readEvent(self.ev_arena.allocator()) catch |e| switch (e) {
            error.EndOfStream => {
                if (self.stat == null) self.stat = .{
                    .code = .internal,
                    .message = if (self.state == .open) "stream ended without trailers" else "stream ended without grpc-status",
                };
                self.state = .done;
                return;
            },
            error.ConnectionClosed => {
                if (self.stat == null) self.stat = .{ .code = .unavailable, .message = "connection closed" };
                self.state = .done;
                return e;
            },
            // Local cancel() (or a peer RST raced with it) woke a blocked
            // readEvent. Surface it as a cancelled status, not a raw error.
            error.StreamCancelled => {
                if (self.stat == null) self.stat = .{ .code = .cancelled, .message = "cancelled" };
                self.state = .done;
                return;
            },
            else => return e,
        };
        switch (ev) {
            .headers => |hd| try self.onHeaders(hd.headers, hd.end_stream),
            .data => {
                // While `state == .awaiting_headers`, `step()` runs via `readEvent`;
                // any DATA arriving before initial HEADERS is a protocol violation.
                // Once `state == .open`, body bytes are consumed via `Stream.readBody`.
                if (self.stat == null) self.stat = .{
                    .code = .internal,
                    .message = "DATA received before response headers",
                };
                self.abandon();
            },
            .rst => |r| {
                if (self.stat == null) self.stat = .{
                    .code = status_mod.codeFromH2Error(r.code),
                    .message = "stream reset by server",
                };
                self.state = .done;
            },
            .goaway => {
                if (self.stat == null) self.stat = .{
                    .code = .unavailable,
                    .message = "stream refused by server GOAWAY (safe to retry)",
                };
                self.state = .done;
            },
        }
    }

    fn onHeaders(self: *RawCall, hs: []const h2.hpack.Header, end_stream: bool) !void {
        const arena = self.arena_state.allocator();
        switch (self.state) {
            .awaiting_headers => {
                const http_status = findHeader(hs, ":status") orelse "";
                const parsed = std.fmt.parseInt(u16, http_status, 10) catch 0;
                // RFC 9113 §8.1: non-101 1xx informational headers (e.g. 100
                // Continue, 103 Early Hints) precede the final response HEADERS
                // without ending the stream; ignore them and keep waiting.
                if (!end_stream and parsed >= 100 and parsed < 200 and parsed != 101) {
                    return;
                }
                if (parsed != 200) {
                    const code = status_mod.codeFromHttpStatus(parsed);
                    const msg = std.fmt.allocPrint(arena, "unexpected HTTP status \"{s}\"", .{http_status}) catch |e| {
                        self.stat = .{ .code = code, .message = "unexpected HTTP status" };
                        self.abandon();
                        return e;
                    };
                    try self.rejectHeadResponse(arena, hs, end_stream, .{
                        .code = code,
                        .message = msg,
                    });
                    return;
                }
                const ct = findHeader(hs, "content-type") orelse "";
                if (!isGrpcContentType(ct)) {
                    const msg = std.fmt.allocPrint(arena, "bad content-type \"{s}\"", .{ct}) catch |e| {
                        self.stat = .{ .code = .internal, .message = "bad content-type" };
                        self.abandon();
                        return e;
                    };
                    try self.rejectHeadResponse(arena, hs, end_stream, .{
                        .code = .internal,
                        .message = msg,
                    });
                    return;
                }
                if (end_stream) {
                    // Trailers-Only: the whole response is this one HEADERS block.
                    // `readEvent` has already popped it from the h2 queue, so OOM
                    // here must commit `resource_exhausted` and end the call rather
                    // than letting a later `finish()` hit `EndOfStream` -> `internal`.
                    const st = parseTrailerStatus(arena, hs, true) catch |e| return self.failOom(e);
                    const tr = dupEntries(arena, hs) catch |e| return self.failOom(e);
                    self.stat = st;
                    self.resp_trailers = tr;
                    self.state = .done;
                    return;
                }
                if (findHeader(hs, "grpc-encoding")) |enc| {
                    if (!std.mem.eql(u8, enc, "identity")) {
                        const msg = std.fmt.allocPrint(arena, "unsupported grpc-encoding \"{s}\"", .{enc}) catch |e| {
                            self.stat = .{ .code = .internal, .message = "unsupported grpc-encoding" };
                            self.abandon();
                            return e;
                        };
                        self.stat = .{
                            .code = .internal,
                            .message = msg,
                        };
                        self.abandon();
                        return;
                    }
                }
                const hdrs = dupEntries(arena, hs) catch |e| return self.failOom(e);
                self.resp_headers = hdrs;
                self.state = .open;
            },
            .open => {
                if (!end_stream) {
                    // HTTP/2 trailing HEADERS must carry END_STREAM (RFC 9113 §8.1).
                    self.stat = .{
                        .code = .internal,
                        .message = "mid-stream HEADERS without END_STREAM",
                    };
                    self.abandon();
                    return;
                }
                const st = parseTrailerStatus(arena, hs, false) catch |e| return self.failOom(e);
                const tr = dupEntries(arena, hs) catch |e| return self.failOom(e);
                self.stat = st;
                self.resp_trailers = tr;
                self.state = .done;
            },
            .done => {},
        }
    }

    /// Records an invalid initial HEADERS block: preserves trailers if the
    /// peer already closed the stream, otherwise cancels and ends the call.
    /// `stat` is already a non-OK HTTP/content-type mapping, so it is committed
    /// before duplicating trailers and preserved even if `dupEntries` OOMs.
    fn rejectHeadResponse(
        self: *RawCall,
        arena: std.mem.Allocator,
        hs: []const h2.hpack.Header,
        end_stream: bool,
        stat: Status,
    ) !void {
        self.stat = stat;
        if (end_stream) {
            self.resp_trailers = dupEntries(arena, hs) catch |e| {
                self.abandon();
                return e;
            };
            self.state = .done;
        } else {
            self.abandon();
        }
    }

    /// Commits `resource_exhausted` and abandons the stream after an OOM on an
    /// already-popped inbound event, preventing later `recvMessage`/`finish`
    /// calls from misreporting the broken stream as an internal protocol error.
    fn failOom(self: *RawCall, err: anyerror) anyerror {
        if (self.stat == null) self.stat = .{
            .code = .resource_exhausted,
            .message = "out of memory",
        };
        self.abandon();
        return err;
    }

    /// Cancels the underlying stream by ID and ends the call (used on protocol
    /// violations so the server stops sending).
    fn abandon(self: *RawCall) void {
        self.chan.h2c.cancelStream(self.stream_id) catch {};
        self.state = .done;
    }
};

fn isGrpcContentType(ct: []const u8) bool {
    const prefix = "application/grpc";
    if (ct.len < prefix.len) return false;
    if (!std.ascii.eqlIgnoreCase(ct[0..prefix.len], prefix)) return false;
    if (ct.len == prefix.len) return true;
    return ct[prefix.len] == '+' or ct[prefix.len] == ';';
}

fn findHeader(hs: []const h2.hpack.Header, name: []const u8) ?[]const u8 {
    for (hs) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
    }
    return null;
}

/// Copies non-pseudo headers (minus grpc-status/grpc-message) into `arena`.
fn dupEntries(arena: std.mem.Allocator, hs: []const h2.hpack.Header) !Metadata {
    var list: std.ArrayList(Metadata.Entry) = .empty;
    for (hs) |h| {
        if (h.name.len == 0 or h.name[0] == ':') continue;
        if (std.ascii.eqlIgnoreCase(h.name, "grpc-status")) continue;
        if (std.ascii.eqlIgnoreCase(h.name, "grpc-message")) continue;
        try list.append(arena, .{
            .name = try arena.dupe(u8, h.name),
            .value = try arena.dupe(u8, h.value),
        });
    }
    return .{ .entries = list.items };
}

fn parseTrailerStatus(arena: std.mem.Allocator, hs: []const h2.hpack.Header, trailers_only: bool) !Status {
    const msg: []const u8 = if (findHeader(hs, "grpc-message")) |m|
        try status_mod.percentDecode(arena, m)
    else
        "";
    if (findHeader(hs, "grpc-status")) |gs| {
        return .{ .code = status_mod.codeFromGrpcStatus(gs), .message = msg };
    }
    if (trailers_only) {
        return .{ .code = .internal, .message = "trailers-only response without grpc-status" };
    }
    return .{ .code = .internal, .message = "missing grpc-status in trailers" };
}

/// Typed wrapper over RawCall for a comptime Method value. Same lifecycle
/// and threading rules as RawCall.
pub fn Call(comptime M: anytype) type {
    const Req = @TypeOf(M).Req;
    const Res = @TypeOf(M).Res;
    return struct {
        raw: RawCall,

        const Self = @This();

        pub fn send(self: *Self, msg: Req) !void {
            if (self.raw.send_closed) return error.StreamClosed;
            const bytes = try M.encode_req(self.raw.chan.gpa, msg);
            defer self.raw.chan.gpa.free(bytes);
            try self.raw.sendMessage(bytes);
        }

        pub fn recv(self: *Self, arena: std.mem.Allocator) !?Res {
            const bytes = (try self.raw.recvMessage(arena)) orelse return null;
            return try M.decode_res(arena, bytes);
        }

        pub fn closeSend(self: *Self) !void {
            return self.raw.closeSend();
        }

        /// Blocks until the response HEADERS arrive; empty for Trailers-Only.
        /// Returned Metadata is owned by the call until `deinit()`.
        pub fn header(self: *Self) !Metadata {
            return self.raw.header();
        }

        /// Drains any remaining messages and returns the final Status.
        /// `Status.message` is owned by the call and invalidated by `deinit()`;
        /// use `finishInto(arena)` if the Status must outlive the call.
        pub fn finish(self: *Self) !Status {
            return self.raw.finish();
        }

        /// Like `finish()`, but dupes any non-empty `Status.message` into
        /// `arena` so the returned Status remains valid after `deinit()`.
        pub fn finishInto(self: *Self, arena: std.mem.Allocator) !Status {
            return self.raw.finishInto(arena);
        }

        /// Trailer metadata (excluding grpc-status/grpc-message); valid after
        /// `finish()`/`recv() == null`, owned by the call until `deinit()`.
        pub fn trailers(self: *const Self) Metadata {
            return self.raw.trailers();
        }

        pub fn streamId(self: *const Self) u31 {
            return self.raw.streamId();
        }

        pub fn setPriority(self: *Self, prio: h2.StreamPriority) !void {
            return self.raw.setPriority(prio);
        }

        pub fn cancel(self: *Self) void {
            self.raw.cancel();
        }

        pub fn deinit(self: *Self) void {
            self.raw.deinit();
        }
    };
}

// ---- receive state machine tests ----

// Hand-write gRPC message frames (server side). Prefix and payload go in two
// separate writes — each write is an independent DATA frame, which also
// exercises the client's cross-DATA reassembly.
fn writeMsgFrames(res: anytype, payload: []const u8) !void {
    var prefix: [5]u8 = .{ 0, 0, 0, 0, 0 };
    std.mem.writeInt(u32, prefix[1..5], @intCast(payload.len), .big);
    try res.write(&prefix);
    try res.write(payload);
}

fn readAllBody(ctx: *h2.Context, buf: []u8) !usize {
    var n: usize = 0;
    if (ctx.body_reader) |br| {
        while (true) {
            const r = try br.read(buf[n..]);
            if (r == 0) break;
            n += r;
        }
    }
    return n;
}

fn unaryEchoHandler(ctx: *h2.Context) anyerror!void {
    var buf: [256]u8 = undefined;
    const n = try readAllBody(ctx, &buf);
    ctx.res.status(200);
    try ctx.res.header("content-type", "application/grpc");
    try ctx.res.header("x-server", "loopback");
    try ctx.res.write(buf[0..n]); // echo verbatim (already includes the 5-byte prefix)
    try ctx.res.trailer("grpc-status", "0");
    try ctx.res.trailer("x-trailer", "tv");
    try ctx.res.finish();
}

fn serverStream3Handler(ctx: *h2.Context) anyerror!void {
    var buf: [256]u8 = undefined;
    _ = try readAllBody(ctx, &buf);
    ctx.res.status(200);
    try ctx.res.header("content-type", "application/grpc");
    try writeMsgFrames(ctx.res, "m0");
    try writeMsgFrames(ctx.res, "m1");
    try writeMsgFrames(ctx.res, "m2");
    try ctx.res.trailer("grpc-status", "0");
    try ctx.res.finish();
}

fn notFoundHandler(ctx: *h2.Context) anyerror!void {
    var buf: [256]u8 = undefined;
    _ = try readAllBody(ctx, &buf);
    ctx.res.status(200);
    try ctx.res.header("content-type", "application/grpc");
    try ctx.res.trailer("grpc-status", "5");
    try ctx.res.trailer("grpc-message", "no%20such%20thing");
    try ctx.res.finish();
}

test "unary round-trip: message, response headers, trailers, OK status" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, unaryEchoHandler, null, .{});
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var call = try lb.chan.startRaw("/test.Svc/Echo", .{});
    defer call.deinit();
    try call.sendMessage("hello");
    try call.closeSend();

    const hdrs = try call.header();
    try testing.expectEqualStrings("loopback", hdrs.get("x-server").?);

    const msg = (try call.recvMessage(arena)).?;
    try testing.expectEqualStrings("hello", msg);
    try testing.expect((try call.recvMessage(arena)) == null);

    const st = try call.finish();
    try testing.expect(st.isOk());
    try testing.expectEqualStrings("tv", call.trailers().get("x-trailer").?);
}

test "server streaming: three messages split across DATA frames" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, serverStream3Handler, null, .{});
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var call = try lb.chan.startRaw("/test.Svc/Stream", .{});
    defer call.deinit();
    try call.sendMessage("req");
    try call.closeSend();

    var i: usize = 0;
    while (try call.recvMessage(arena)) |m| : (i += 1) {
        var expect_buf: [2]u8 = .{ 'm', '0' + @as(u8, @intCast(i)) };
        try testing.expectEqualStrings(&expect_buf, m);
    }
    try testing.expectEqual(@as(usize, 3), i);
    try testing.expect((try call.finish()).isOk());
}

test "non-OK status with percent-decoded message" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, notFoundHandler, null, .{});
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();

    var call = try lb.chan.startRaw("/test.Svc/Nope", .{});
    defer call.deinit();
    try call.sendMessage("x");
    try call.closeSend();
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    const st = try call.finish();
    try testing.expectEqual(status_mod.Code.not_found, st.code);
    try testing.expectEqualStrings("no such thing", st.message);
}

// ---- abnormal-path tests (raw-frame peer) ----

test "RST_STREAM(CANCEL) maps to cancelled status" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();

    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;
    try rp.writeRst(sid, .cancel);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    // Event order: .rst event → state=done → recvMessage returns null (stream ended).
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    const st = try call.finish();
    try testing.expectEqual(status_mod.Code.cancelled, st.code);
}

test "true Trailers-Only: single HEADERS with END_STREAM carries the status" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();

    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try blk.literal(testing.allocator, "grpc-status", "12");
    try blk.literal(testing.allocator, "grpc-message", "unimplemented");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, blk.buf.items);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    const st = try call.finish();
    try testing.expectEqual(status_mod.Code.unimplemented, st.code);
    try testing.expectEqualStrings("unimplemented", st.message);
    // header() returns an empty Metadata under Trailers-Only.
    try testing.expectEqual(@as(usize, 0), (try call.header()).entries.len);
}

test "trailers missing grpc-status map to internal" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();

    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // Initial HEADERS (200 + grpc content-type, no END_STREAM).
    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);
    // trailers without grpc-status.
    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "x-oops", "1");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    try testing.expectEqual(status_mod.Code.internal, (try call.finish()).code);
}

test "non-grpc content-type maps to internal and cancels the stream" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();

    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "text/html");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    try testing.expectEqual(status_mod.Code.internal, (try call.finish()).code);
    // The client should emit RST_STREAM (abandon).
    const rst = try rp.readUntil(.rst_stream);
    testing.allocator.free(rst.payload);
}

test "compressed-flag message errors and surfaces internal status" {
    var lb: testutil.Loopback = undefined;
    const lbh = struct {
        fn h(ctx: *h2.Context) anyerror!void {
            var buf: [64]u8 = undefined;
            _ = try readAllBody(ctx, &buf);
            ctx.res.status(200);
            try ctx.res.header("content-type", "application/grpc");
            try ctx.res.write(&.{ 1, 0, 0, 0, 0 }); // compressed flag = 1
            try ctx.res.trailer("grpc-status", "0");
            try ctx.res.finish();
        }
    };
    try lb.start(testing.io, testing.allocator, lbh.h, null, .{});
    defer lb.stop();

    var call = try lb.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.sendMessage("x");
    try call.closeSend();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try testing.expectError(error.CompressedUnsupported, call.recvMessage(arena_state.allocator()));
    try testing.expectEqual(status_mod.Code.internal, (try call.finish()).code);
}

const CancelReceiver = struct {
    call: *RawCall,
    got_null: bool = false,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *CancelReceiver) void {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        // A cancel wakes readEvent → StreamCancelled → step() ends the call, so
        // recvMessage returns null (not a Zig error). `catch null` is just belt.
        const m = self.call.recvMessage(arena_state.allocator()) catch null;
        self.got_null = (m == null);
        self.done.store(true, .release);
    }
};

test "cancel() from another thread unblocks recvMessage with cancelled status" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    // Drain the client's HEADERS; the peer then stays silent so the receiver
    // thread blocks in readEvent until the cancel wakes it.
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);

    var recv: CancelReceiver = .{ .call = &call };
    const th = try std.Thread.spawn(.{}, CancelReceiver.run, .{&recv});
    // Give the receiver a moment to block, so we exercise the wake path.
    std.Io.sleep(testing.io, .{ .nanoseconds = 20 * std.time.ns_per_ms }, .awake) catch {};
    call.cancel();
    th.join();

    try testing.expect(recv.got_null);
    try testing.expectEqual(status_mod.Code.cancelled, (try call.finish()).code);
}

// ---- typed Call(M) / start / unary tests ----

const codec_mod = @import("codec.zig");
const TestMsg = struct {
    text: []const u8 = "",

    pub fn encode(self: TestMsg, gpa: std.mem.Allocator) ![]u8 {
        return gpa.dupe(u8, self.text);
    }

    pub fn decode(arena: std.mem.Allocator, bytes: []const u8) !TestMsg {
        return .{ .text = try arena.dupe(u8, bytes) };
    }
};
const EchoM = codec_mod.Method(TestMsg, TestMsg){ .path = "/test.Svc/Echo" };

test "typed unary convenience round-trips" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, unaryEchoHandler, null, .{});
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const reply = try lb.chan.unary(EchoM, arena_state.allocator(), .{ .text = "ping" }, .{});
    try testing.expectEqualStrings("ping", reply.text);
}

test "typed unary surfaces non-OK via error.RpcFailed and status_out" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, notFoundHandler, null, .{});
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var st: Status = undefined;
    try testing.expectError(error.RpcFailed, lb.chan.unary(
        EchoM,
        arena_state.allocator(),
        .{ .text = "x" },
        .{ .status_out = &st },
    ));
    try testing.expectEqual(status_mod.Code.not_found, st.code);
    try testing.expectEqualStrings("no such thing", st.message);
}

fn bidiEchoHandler(ctx: *h2.Context) anyerror!void {
    ctx.res.status(200);
    try ctx.res.header("content-type", "application/grpc");
    if (ctx.body_reader) |br| {
        var tmp: [512]u8 = undefined;
        while (true) {
            const n = try br.read(&tmp);
            if (n == 0) break;
            try ctx.res.write(tmp[0..n]); // read-and-echo: full-duplex ping-pong
        }
    }
    try ctx.res.trailer("grpc-status", "0");
    try ctx.res.finish();
}

test "typed bidi ping-pong on one stream" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, bidiEchoHandler, null, .{});
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var call = try lb.chan.start(EchoM, .{});
    defer call.deinit();

    try call.send(.{ .text = "one" });
    try testing.expectEqualStrings("one", (try call.recv(arena)).?.text);
    try call.send(.{ .text = "two" });
    try testing.expectEqualStrings("two", (try call.recv(arena)).?.text);
    try call.closeSend();
    try testing.expect((try call.recv(arena)) == null);
    try testing.expect((try call.finish()).isOk());
}

test "DATA before response HEADERS is a protocol error, not a message" {
    // Previously the bytes were fed into the assembler and surfaced as a
    // perfectly ordinary message with an OK status. `header()` also drives
    // step() without ever calling assembler.next(), so max_recv_message_size
    // never applied and a peer could grow the buffer without bound.
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // A complete, well-formed gRPC message — but sent before any HEADERS.
    const msg = [_]u8{ 0, 0, 0, 0, 4 } ++ "oops".*;
    try rp.writeFrame(.data, 0, sid, &msg);
    // Then a response that would otherwise look entirely normal.
    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);
    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "grpc-status", "0");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    // No message is delivered, and the call ends internal rather than OK
    // (rejected either by zig-http2's stream validator as RST(PROTOCOL_ERROR)
    // or by RawCall's awaiting_headers guard).
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    const st = try call.finish();
    try testing.expectEqual(status_mod.Code.internal, st.code);
    try testing.expect(st.message.len > 0);
    // Peer receives RST_STREAM either way.
    const rst = try rp.readUntil(.rst_stream);
    testing.allocator.free(rst.payload);
}

/// Runs the blocking `header()` on its own thread so the test can put a
/// deadline on it: without the DATA-before-HEADERS guard, `header()` never
/// returns (it keeps consuming DATA and waiting for headers that never come),
/// and a test that called it inline would hang the suite instead of failing.
const HeaderWaiter = struct {
    call: *RawCall,
    entries: usize = 0,
    err: ?anyerror = null,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *HeaderWaiter) void {
        if (self.call.header()) |md| {
            self.entries = md.entries.len;
        } else |e| self.err = e;
        self.done.store(true, .release);
    }
};

test "header() ends on DATA-before-HEADERS instead of buffering forever" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // The unbounded path: header() loops on step() and never calls
    // assembler.next(), so each of these used to be appended with no size cap.
    var chunk: [1024]u8 = @splat('x');
    var i: usize = 0;
    while (i < 8) : (i += 1) try rp.writeFrame(.data, 0, sid, &chunk);

    var w: HeaderWaiter = .{ .call = &call };
    const th = try std.Thread.spawn(.{}, HeaderWaiter.run, .{&w});
    var finished = false;
    var waited: u64 = 0;
    while (waited < 2000) : (waited += 20) {
        if (w.done.load(.acquire)) {
            finished = true;
            break;
        }
        std.Io.sleep(testing.io, .{ .nanoseconds = 20 * std.time.ns_per_ms }, .awake) catch {};
    }
    // Release the thread either way so join() returns and the failure below is
    // what reports the problem.
    if (!finished) call.cancel();
    th.join();

    try testing.expect(finished);
    try testing.expectEqual(@as(usize, 0), w.entries); // Trailers-Only-shaped empty
    try testing.expectEqual(status_mod.Code.internal, (try call.finish()).code);
    try testing.expectEqual(RawCall.State.done, call.state);
}

/// Blocks in `recvMessage` waiting for a message the peer never sends, so a
/// test can check what another thread's `header()` does while it holds nothing
/// but a parked `readEvent`.
const BlockedRecv = struct {
    call: *RawCall,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *BlockedRecv) void {
        var a = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer a.deinit();
        _ = self.call.recvMessage(a.allocator()) catch {};
        self.done.store(true, .release);
    }
};

const HeaderRacer = struct {
    call: *RawCall,
    saw_content_type: bool = false,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *HeaderRacer) void {
        if (self.call.header()) |md| {
            self.saw_content_type = md.get("content-type") != null;
        } else |_| {}
        self.done.store(true, .release);
    }
};

test "header() answers while another thread is parked in recvMessage" {
    // Serializing the receive path on one mutex is right, but `header()` must
    // not queue behind a receiver waiting for the *next* message: on a
    // server-streaming call that is an unbounded wait for a value already in
    // hand. The head_settled fast path is what makes this return.
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // Response headers only — no message, no trailers.
    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);

    // Receiver consumes those HEADERS and then parks waiting for DATA.
    var recv: BlockedRecv = .{ .call = &call };
    const th_recv = try std.Thread.spawn(.{}, BlockedRecv.run, .{&recv});
    std.Io.sleep(testing.io, .{ .nanoseconds = 100 * std.time.ns_per_ms }, .awake) catch {};

    var racer: HeaderRacer = .{ .call = &call };
    const th_hdr = try std.Thread.spawn(.{}, HeaderRacer.run, .{&racer});
    var header_returned = false;
    var waited: u64 = 0;
    while (waited < 2000) : (waited += 20) {
        if (racer.done.load(.acquire)) {
            header_returned = true;
            break;
        }
        std.Io.sleep(testing.io, .{ .nanoseconds = 20 * std.time.ns_per_ms }, .awake) catch {};
    }
    // Sample before unblocking: the receiver must still be parked, which is
    // what makes this a real test of the fast path rather than of timing.
    const recv_still_parked = !recv.done.load(.acquire);

    // Release everyone: trailers end the stream.
    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "grpc-status", "0");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);
    th_recv.join();
    th_hdr.join();

    try testing.expect(header_returned);
    try testing.expect(recv_still_parked);
    try testing.expect(racer.saw_content_type);
}

test "header() started before HEADERS is not stuck behind a parked receiver" {
    // The slow path, which the fast-path test above does not reach: both
    // threads start while the head phase is still undecided, so header() finds
    // head_settled == false AND the receiver already holding recv_mu. Waiting
    // on the mutex would mean waiting for the first message (or the end of the
    // stream), because the receiver reacquires nothing — it never lets go.
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // Receiver first, with nothing to consume yet: it takes recv_mu and parks.
    var recv: BlockedRecv = .{ .call = &call };
    const th_recv = try std.Thread.spawn(.{}, BlockedRecv.run, .{&recv});
    std.Io.sleep(testing.io, .{ .nanoseconds = 100 * std.time.ns_per_ms }, .awake) catch {};

    // header() now enters with the head phase undecided and the lock taken.
    var racer: HeaderRacer = .{ .call = &call };
    const th_hdr = try std.Thread.spawn(.{}, HeaderRacer.run, .{&racer});
    std.Io.sleep(testing.io, .{ .nanoseconds = 100 * std.time.ns_per_ms }, .awake) catch {};

    // Only now do the headers arrive. The receiver consumes them and goes
    // straight back to waiting for DATA, still holding recv_mu.
    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);

    var header_returned = false;
    var waited: u64 = 0;
    while (waited < 2000) : (waited += 20) {
        if (racer.done.load(.acquire)) {
            header_returned = true;
            break;
        }
        std.Io.sleep(testing.io, .{ .nanoseconds = 20 * std.time.ns_per_ms }, .awake) catch {};
    }
    const recv_still_parked = !recv.done.load(.acquire);

    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "grpc-status", "0");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);
    th_recv.join();
    th_hdr.join();

    try testing.expect(header_returned);
    try testing.expect(recv_still_parked);
    try testing.expect(racer.saw_content_type);
}

test "header() drives the receive path itself when no receiver is running" {
    // The other half of the slow path: nobody holds recv_mu, so header() must
    // take it and step() until the headers land — otherwise waiting on
    // head_cond would hang, since nothing else would ever decide the phase.
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);

    const md = try call.header();
    try testing.expectEqualStrings("application/grpc", md.get("content-type").?);
}

fn manyMessagesHandler(ctx: *h2.Context) anyerror!void {
    var buf: [64]u8 = undefined;
    _ = try readAllBody(ctx, &buf);
    ctx.res.status(200);
    try ctx.res.header("content-type", "application/grpc");
    var i: usize = 0;
    while (i < 200) : (i += 1) try writeMsgFrames(ctx.res, "0123456789abcdef");
    try ctx.res.trailer("grpc-status", "0");
    try ctx.res.finish();
}

test "the per-event scratch arena is reused, not regrown, across a long stream" {
    // Guards the reuse: without the `reset(.retain_capacity)` the arena would
    // keep every event's bytes and its capacity would climb with the message
    // count; with a fresh arena per event the field would not exist at all.
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, manyMessagesHandler, null, .{});
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var call = try lb.chan.startRaw("/test.Svc/Many", .{});
    defer call.deinit();
    try call.sendMessage("go");
    try call.closeSend();

    var seen: usize = 0;
    var cap_after_first: usize = 0;
    while (try call.recvMessage(arena)) |m| {
        try testing.expectEqualStrings("0123456789abcdef", m);
        seen += 1;
        if (seen == 1) cap_after_first = call.ev_arena.queryCapacity();
        _ = arena_state.reset(.retain_capacity);
    }
    try testing.expectEqual(@as(usize, 200), seen);
    try testing.expect((try call.finish()).isOk());

    // 200 messages later the scratch is still the size one event needs.
    const cap_at_end = call.ev_arena.queryCapacity();
    try testing.expect(cap_after_first > 0);
    try testing.expect(cap_at_end <= cap_after_first * 2);
}

test "trailers-only with HTTP 200 and no grpc-status is internal, not unknown" {
    // `codeFromHttpStatus(200)` reads as "the peer reported a status we do not
    // recognize"; in fact it reported none, which is a malformed response.
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // Single HEADERS + END_STREAM, 200, grpc content-type, but no grpc-status.
    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, blk.buf.items);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    try testing.expectEqual(status_mod.Code.internal, (try call.finish()).code);
}

test "1xx informational HEADERS before 200 response HEADERS are ignored (#8)" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/X", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // 100 Continue (no END_STREAM), then 200 OK + message + trailers.
    var b100: testutil.RawPeer.HpackBlock = .{};
    defer b100.deinit(testing.allocator);
    try b100.literal(testing.allocator, ":status", "100");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, b100.buf.items);

    var b200: testutil.RawPeer.HpackBlock = .{};
    defer b200.deinit(testing.allocator);
    try b200.status200(testing.allocator);
    try b200.literal(testing.allocator, "content-type", "application/grpc+proto");
    try b200.literal(testing.allocator, "x-after-100", "yes");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, b200.buf.items);

    const msg = [_]u8{ 0, 0, 0, 0, 2 } ++ "ok".*;
    try rp.writeFrame(.data, 0, sid, &msg);

    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "grpc-status", "0");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const hdrs = try call.header();
    try testing.expectEqualStrings("yes", hdrs.get("x-after-100").?);
    try testing.expectEqualStrings("ok", (try call.recvMessage(arena_state.allocator())).?);
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    try testing.expect((try call.finish()).isOk());
}

test "trailers-only checks :status and content-type before trusting grpc-status (#8)" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    // 1) Proxy 502 with END_STREAM + stray grpc-status: 0 must map to unavailable, not OK.
    {
        var call = try rp.chan.startRaw("/test.Svc/BadGateway", .{});
        defer call.deinit();
        try call.closeSend();
        const hf = try rp.readUntil(.headers);
        testing.allocator.free(hf.payload);

        var blk: testutil.RawPeer.HpackBlock = .{};
        defer blk.deinit(testing.allocator);
        try blk.literal(testing.allocator, ":status", "502");
        try blk.literal(testing.allocator, "content-type", "text/html");
        try blk.literal(testing.allocator, "grpc-status", "0");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, hf.hdr.sid, blk.buf.items);

        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
        try testing.expectEqual(status_mod.Code.unavailable, (try call.finish()).code);
    }

    // 2) HTTP 200 with non-gRPC content-type + grpc-status: 0 must map to internal, not OK.
    {
        var call = try rp.chan.startRaw("/test.Svc/Html200", .{});
        defer call.deinit();
        try call.closeSend();
        const hf = try rp.readUntil(.headers);
        testing.allocator.free(hf.payload);

        var blk: testutil.RawPeer.HpackBlock = .{};
        defer blk.deinit(testing.allocator);
        try blk.status200(testing.allocator);
        try blk.literal(testing.allocator, "content-type", "text/html");
        try blk.literal(testing.allocator, "grpc-status", "0");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, hf.hdr.sid, blk.buf.items);

        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
        try testing.expectEqual(status_mod.Code.internal, (try call.finish()).code);
    }
}

test "mid-stream HEADERS without END_STREAM maps to internal and resets the stream (#8)" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/MidHdr", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);

    // Second HEADERS without END_STREAM carrying grpc-status: 0 — illegal trailers.
    var bad: testutil.RawPeer.HpackBlock = .{};
    defer bad.deinit(testing.allocator);
    try bad.literal(testing.allocator, "grpc-status", "0");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, bad.buf.items);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try testing.expect((try call.recvMessage(arena_state.allocator())) == null);
    try testing.expectEqual(status_mod.Code.internal, (try call.finish()).code);
    const rst = try rp.readUntil(.rst_stream);
    testing.allocator.free(rst.payload);
}

test "header() waiter wakes and takes over when recvMessage exits on OOM (#10)" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/OomWake", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // Fail only the first `ev_arena` allocation (inside `readEvent` on `th_recv`,
    // BEFORE `advanceQueue()` pops the initial HEADERS), so `state` stays
    // `.awaiting_headers` and `head_settled` stays false. `releaseRecvMu()` must
    // wake `th_hdr`, which takes over `recv_mu`, consumes the still-queued
    // HEADERS, and returns them cleanly.
    const FailFirst = struct {
        backing: std.mem.Allocator,
        failed: std.atomic.Value(bool) = .init(false),

        fn allocator(self: *@This()) std.mem.Allocator {
            return .{ .ptr = self, .vtable = &.{
                .alloc = alloc,
                .resize = resize,
                .remap = remap,
                .free = free,
            } };
        }
        fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!self.failed.swap(true, .acq_rel)) return null;
            return self.backing.rawAlloc(len, alignment, ret_addr);
        }
        fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.backing.rawResize(memory, alignment, new_len, ret_addr);
        }
        fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.backing.rawRemap(memory, alignment, new_len, ret_addr);
        }
        fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.backing.rawFree(memory, alignment, ret_addr);
        }
    };
    var fail_first: FailFirst = .{ .backing = testing.allocator };
    call.ev_arena.deinit();
    call.ev_arena = std.heap.ArenaAllocator.init(fail_first.allocator());

    var recv: BlockedRecv = .{ .call = &call };
    const th_recv = try std.Thread.spawn(.{}, BlockedRecv.run, .{&recv});
    std.Io.sleep(testing.io, .{ .nanoseconds = 50 * std.time.ns_per_ms }, .awake) catch {};

    var waiter: HeaderWaiter = .{ .call = &call };
    const th_hdr = try std.Thread.spawn(.{}, HeaderWaiter.run, .{&waiter});
    std.Io.sleep(testing.io, .{ .nanoseconds = 50 * std.time.ns_per_ms }, .awake) catch {};

    var b1: testutil.RawPeer.HpackBlock = .{};
    defer b1.deinit(testing.allocator);
    try b1.status200(testing.allocator);
    try b1.literal(testing.allocator, "content-type", "application/grpc");
    try b1.literal(testing.allocator, "x-attempt", "1");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, b1.buf.items);

    th_recv.join();

    var finished = false;
    var waited: u64 = 0;
    while (waited < 2000) : (waited += 20) {
        if (waiter.done.load(.acquire)) {
            finished = true;
            break;
        }
        std.Io.sleep(testing.io, .{ .nanoseconds = 20 * std.time.ns_per_ms }, .awake) catch {};
    }
    if (!finished) call.cancel();
    th_hdr.join();

    try testing.expect(finished);
    try testing.expectEqual(@as(?anyerror, null), waiter.err);
    try testing.expectEqual(@as(usize, 2), waiter.entries);
}

test "recvMessage maps caller arena OutOfMemory to resource_exhausted (#10)" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, unaryEchoHandler, null, .{});
    defer lb.stop();

    var call = try lb.chan.startRaw("/test.Svc/Echo", .{});
    defer call.deinit();
    try call.sendMessage("hello");
    try call.closeSend();

    var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    try testing.expectError(error.OutOfMemory, call.recvMessage(fail.allocator()));
    try testing.expectEqual(status_mod.Code.resource_exhausted, (try call.finish()).code);
}

test "finish() maps step() OutOfMemory to resource_exhausted and settles the call" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/FinishOom", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    // Force `onHeaders` -> `dupEntries` inside `step()` to fail with OOM.
    var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    call.arena_state.deinit();
    call.arena_state = std.heap.ArenaAllocator.init(fail.allocator());

    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try blk.literal(testing.allocator, "x-k", "v");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);

    const st = try call.finish();
    try testing.expectEqual(status_mod.Code.resource_exhausted, st.code);
    try testing.expectEqual(RawCall.State.done, call.state);
    try testing.expect(call.head_settled.load(.acquire));
    // Re-calling finish() returns the settled status without blocking.
    try testing.expectEqual(status_mod.Code.resource_exhausted, (try call.finish()).code);
    // Peer receives RST_STREAM from abandon().
    const rst = try rp.readUntil(.rst_stream);
    testing.allocator.free(rst.payload);
}

test "finishInto dupes status message into caller arena so it outlives call.deinit() (#16)" {
    var caller_arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer caller_arena_state.deinit();
    const caller_arena = caller_arena_state.allocator();

    // 1) RawCall.finishInto on Trailers-Only with a percent-encoded message.
    {
        var rp: testutil.RawPeer = undefined;
        try rp.start(testing.io, testing.allocator);
        defer rp.stop();

        const st = blk: {
            var call = try rp.chan.startRaw("/test.Svc/FinishInto", .{});
            defer call.deinit();
            try call.closeSend();

            const hf = try rp.readUntil(.headers);
            testing.allocator.free(hf.payload);

            var hdrs: testutil.RawPeer.HpackBlock = .{};
            defer hdrs.deinit(testing.allocator);
            try hdrs.status200(testing.allocator);
            try hdrs.literal(testing.allocator, "content-type", "application/grpc");
            try hdrs.literal(testing.allocator, "grpc-status", "5");
            try hdrs.literal(testing.allocator, "grpc-message", "boom%20boom");
            try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, hf.hdr.sid, hdrs.buf.items);

            break :blk try call.finishInto(caller_arena);
        };
        // `call.deinit()` has already freed (and in Debug poisoned) call.arena_state.
        try testing.expectEqual(status_mod.Code.not_found, st.code);
        try testing.expectEqualStrings("boom boom", st.message);
    }

    // 2) Typed Call(M).finishInto on both non-OK and OK (empty message) calls.
    {
        var lb: testutil.Loopback = undefined;
        try lb.start(testing.io, testing.allocator, notFoundHandler, null, .{});
        defer lb.stop();

        const st = blk: {
            var call = try lb.chan.start(EchoM, .{});
            defer call.deinit();
            try call.send(.{ .text = "x" });
            try call.closeSend();
            try testing.expect((try call.recv(caller_arena)) == null);
            break :blk try call.finishInto(caller_arena);
        };
        try testing.expectEqual(status_mod.Code.not_found, st.code);
        try testing.expectEqualStrings("no such thing", st.message);
    }
    {
        var lb: testutil.Loopback = undefined;
        try lb.start(testing.io, testing.allocator, unaryEchoHandler, null, .{});
        defer lb.stop();

        var zero_budget = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
        const st = blk: {
            var call = try lb.chan.start(EchoM, .{});
            defer call.deinit();
            try call.send(.{ .text = "ok" });
            try call.closeSend();
            try testing.expectEqualStrings("ok", (try call.recv(caller_arena)).?.text);
            try testing.expect((try call.recv(caller_arena)) == null);
            // Empty OK message does not allocate in the caller arena.
            break :blk try call.finishInto(zero_budget.allocator());
        };
        try testing.expect(st.isOk());
        try testing.expectEqualStrings("", st.message);
    }
}

test "sendMessage and Call.send fail fast with StreamClosed after closeSend" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, unaryEchoHandler, null, .{});
    defer lb.stop();

    var call = try lb.chan.start(EchoM, .{});
    defer call.deinit();
    try call.send(.{ .text = "ok" });
    try call.closeSend();
    try testing.expectError(error.StreamClosed, call.send(.{ .text = "late" }));
    try testing.expectError(error.StreamClosed, call.raw.sendMessage("late"));

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try testing.expectEqualStrings("ok", (try call.recv(arena_state.allocator())).?.text);
    try testing.expect((try call.recv(arena_state.allocator())) == null);
    try testing.expect((try call.finish()).isOk());
}

test "recvMessage body OOM abandons call with resource_exhausted instead of corrupting framing" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/FeedOom", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    var hdr: testutil.RawPeer.HpackBlock = .{};
    defer hdr.deinit(testing.allocator);
    try hdr.status200(testing.allocator);
    try hdr.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, hdr.buf.items);
    const msg = [_]u8{ 0, 0, 0, 0, 4 } ++ "abcd".*;
    try rp.writeFrame(.data, 0, sid, &msg);

    // Wait for initial HEADERS first so state == .open, then fail payload alloc
    // after `readBody` has already popped the 5-byte frame prefix.
    _ = try call.header();
    var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });

    try testing.expectError(error.OutOfMemory, call.recvMessage(fail.allocator()));
    try testing.expectEqual(RawCall.State.done, call.state);
    try testing.expectEqual(status_mod.Code.resource_exhausted, (try call.finish()).code);
    const rst = try rp.readUntil(.rst_stream);
    testing.allocator.free(rst.payload);
}

test "trailer dupEntries OOM does not leave stat partially committed as OK" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/TrailerOom", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    var hdr: testutil.RawPeer.HpackBlock = .{};
    defer hdr.deinit(testing.allocator);
    try hdr.status200(testing.allocator);
    try hdr.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, hdr.buf.items);
    _ = try call.header();

    // Fail the first allocation in arena_state when trailing HEADERS arrive.
    // parseTrailerStatus allocates nothing when grpc-message is absent, so
    // dupEntries is the first allocation and must not leave self.stat = .ok.
    var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    call.arena_state.deinit();
    call.arena_state = std.heap.ArenaAllocator.init(fail.allocator());

    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "grpc-status", "0");
    try tblk.literal(testing.allocator, "x-tr", "v");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);

    const st = try call.finish();
    try testing.expectEqual(status_mod.Code.resource_exhausted, st.code);
}

test "recvMessage OOM on trailing HEADERS preserves resource_exhausted in finish()" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.startRaw("/test.Svc/RecvTrailerOom", .{});
    defer call.deinit();
    try call.closeSend();
    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;

    var hdr: testutil.RawPeer.HpackBlock = .{};
    defer hdr.deinit(testing.allocator);
    try hdr.status200(testing.allocator);
    try hdr.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, hdr.buf.items);
    _ = try call.header();

    var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    call.arena_state.deinit();
    call.arena_state = std.heap.ArenaAllocator.init(fail.allocator());

    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "grpc-status", "0");
    try tblk.literal(testing.allocator, "x-tr", "v");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);

    var msg_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer msg_arena.deinit();
    try testing.expectError(error.OutOfMemory, call.recvMessage(msg_arena.allocator()));
    try testing.expectEqual(RawCall.State.done, call.state);
    // Subsequent finish() must see resource_exhausted, not EndOfStream -> internal.
    try testing.expectEqual(status_mod.Code.resource_exhausted, (try call.finish()).code);
}

test "recvMessage OOM on Trailers-Only, initial HEADERS, and rejectHeadResponse settles stat" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var msg_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer msg_arena.deinit();

    // 1) Trailers-Only OOM in recvMessage -> finish() is resource_exhausted, not internal.
    {
        var call = try rp.chan.startRaw("/test.Svc/ToOom", .{});
        defer call.deinit();
        try call.closeSend();
        const hf = try rp.readUntil(.headers);
        testing.allocator.free(hf.payload);

        var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
        call.arena_state.deinit();
        call.arena_state = std.heap.ArenaAllocator.init(fail.allocator());

        var blk: testutil.RawPeer.HpackBlock = .{};
        defer blk.deinit(testing.allocator);
        try blk.status200(testing.allocator);
        try blk.literal(testing.allocator, "content-type", "application/grpc");
        try blk.literal(testing.allocator, "grpc-status", "0");
        try blk.literal(testing.allocator, "x-tr", "v");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, hf.hdr.sid, blk.buf.items);

        try testing.expectError(error.OutOfMemory, call.recvMessage(msg_arena.allocator()));
        try testing.expectEqual(RawCall.State.done, call.state);
        try testing.expect(call.head_settled.load(.acquire));
        try testing.expectEqual(status_mod.Code.resource_exhausted, (try call.finish()).code);
    }

    // 2) Initial response HEADERS dupEntries OOM -> abandons stream so following DATA
    // cannot be misread as "DATA received before response headers".
    {
        var call = try rp.chan.startRaw("/test.Svc/InitHdrOom", .{});
        defer call.deinit();
        try call.closeSend();
        const hf = try rp.readUntil(.headers);
        testing.allocator.free(hf.payload);
        const sid = hf.hdr.sid;

        var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
        call.arena_state.deinit();
        call.arena_state = std.heap.ArenaAllocator.init(fail.allocator());

        var blk: testutil.RawPeer.HpackBlock = .{};
        defer blk.deinit(testing.allocator);
        try blk.status200(testing.allocator);
        try blk.literal(testing.allocator, "content-type", "application/grpc");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);
        const body = [_]u8{ 0, 0, 0, 0, 2 } ++ "ok".*;
        try rp.writeFrame(.data, 0, sid, &body);

        try testing.expectError(error.OutOfMemory, call.recvMessage(msg_arena.allocator()));
        try testing.expectEqual(RawCall.State.done, call.state);
        try testing.expect(call.head_settled.load(.acquire));
        try testing.expectEqual(status_mod.Code.resource_exhausted, (try call.finish()).code);
        const rst = try rp.readUntil(.rst_stream);
        testing.allocator.free(rst.payload);
    }

    // 3) rejectHeadResponse (HTTP 502 + END_STREAM) OOM inside dupEntries preserves
    // the already-mapped `.unavailable` status with empty trailers.
    {
        var call = try rp.chan.startRaw("/test.Svc/RejectDupOom", .{});
        defer call.deinit();
        try call.closeSend();
        const hf = try rp.readUntil(.headers);
        testing.allocator.free(hf.payload);

        // Allow 1 arena chunk for allocPrint("unexpected HTTP status \"502\""),
        // then fail the next allocation inside dupEntries.
        var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 1 });
        call.arena_state.deinit();
        call.arena_state = std.heap.ArenaAllocator.init(fail.allocator());

        var blk: testutil.RawPeer.HpackBlock = .{};
        defer blk.deinit(testing.allocator);
        try blk.literal(testing.allocator, ":status", "502");
        try blk.literal(testing.allocator, "content-type", "text/html");
        // Exceed ArenaAllocator's initial chunk so allocPrint succeeds on the
        // first backing allocation and dupEntries deterministically hits OOM.
        const pad: [100]u8 = @splat('x');
        for (0..64) |_| try blk.literal(testing.allocator, "x-proxy-pad", &pad);
        try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, hf.hdr.sid, blk.buf.items);

        try testing.expectError(error.OutOfMemory, call.recvMessage(msg_arena.allocator()));
        try testing.expectEqual(RawCall.State.done, call.state);
        try testing.expectEqual(@as(usize, 0), call.trailers().entries.len);
        const st = try call.finish();
        try testing.expectEqual(status_mod.Code.unavailable, st.code);
        try testing.expectEqualStrings("unexpected HTTP status \"502\"", st.message);
    }

    // 4) rejectHeadResponse (HTTP 502 + END_STREAM) OOM inside allocPrint itself
    // still preserves `.unavailable` with static fallback message.
    {
        var call = try rp.chan.startRaw("/test.Svc/RejectMsgOom", .{});
        defer call.deinit();
        try call.closeSend();
        const hf = try rp.readUntil(.headers);
        testing.allocator.free(hf.payload);

        var fail = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
        call.arena_state.deinit();
        call.arena_state = std.heap.ArenaAllocator.init(fail.allocator());

        var blk: testutil.RawPeer.HpackBlock = .{};
        defer blk.deinit(testing.allocator);
        try blk.literal(testing.allocator, ":status", "502");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, hf.hdr.sid, blk.buf.items);

        try testing.expectError(error.OutOfMemory, call.recvMessage(msg_arena.allocator()));
        try testing.expectEqual(RawCall.State.done, call.state);
        const st = try call.finish();
        try testing.expectEqual(status_mod.Code.unavailable, st.code);
        try testing.expectEqualStrings("unexpected HTTP status", st.message);
    }
}

test "Stream.readBody reassembles >64KiB messages without ev_arena growth and detects DATA+END_STREAM / mid-message EOF" {
    // 1) 150 KiB response message (> 64 KiB direct_alloc_cap) reassembles cleanly
    //    into a general-purpose allocator with exact slice ownership and zero ev_arena growth.
    {
        const BigHandler = struct {
            fn handle(ctx: *h2.Context) anyerror!void {
                var req_buf: [64]u8 = undefined;
                _ = try readAllBody(ctx, &req_buf);
                ctx.res.status(200);
                try ctx.res.header("content-type", "application/grpc");
                const payload_len: u32 = 150 * 1024;
                const prefix = frame.encodePrefix(payload_len);
                try ctx.res.write(&prefix);
                var chunk: [25 * 1024]u8 = undefined;
                for (0..6) |part| {
                    for (&chunk, 0..) |*b, idx| b.* = @truncate((part * chunk.len + idx) *% 17 +% 3);
                    try ctx.res.write(&chunk);
                }
                try ctx.res.trailer("grpc-status", "0");
                try ctx.res.finish();
            }
        };

        var lb: testutil.Loopback = undefined;
        try lb.start(testing.io, testing.allocator, BigHandler.handle, null, .{});
        defer lb.stop();

        var call = try lb.chan.startRaw("/test.Svc/Big", .{});
        defer call.deinit();
        try call.sendMessage("go");
        try call.closeSend();

        _ = try call.header();
        const cap_before_body = call.ev_arena.queryCapacity();
        const msg = (try call.recvMessage(testing.allocator)).?;
        defer testing.allocator.free(msg);
        try testing.expectEqual(@as(usize, 150 * 1024), msg.len);
        for (msg, 0..) |b, idx| {
            try testing.expectEqual(@as(u8, @truncate(idx *% 17 +% 3)), b);
        }
        try testing.expect((try call.recvMessage(testing.allocator)) == null);
        try testing.expect((try call.finish()).isOk());
        try testing.expectEqual(cap_before_body, call.ev_arena.queryCapacity());
    }

    // 2) DATA+END_STREAM without trailers surfaces internal ("stream ended without trailers"),
    //    and truncated message before trailers surfaces internal ("stream ended mid-message").
    {
        var rp: testutil.RawPeer = undefined;
        try rp.start(testing.io, testing.allocator);
        defer rp.stop();

        var c1 = try rp.chan.startRaw("/test.Svc/NoTrailers", .{});
        defer c1.deinit();
        try c1.closeSend();
        const hf1 = try rp.readUntil(.headers);
        testing.allocator.free(hf1.payload);

        var blk1: testutil.RawPeer.HpackBlock = .{};
        defer blk1.deinit(testing.allocator);
        try blk1.status200(testing.allocator);
        try blk1.literal(testing.allocator, "content-type", "application/grpc");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers, hf1.hdr.sid, blk1.buf.items);
        const complete_msg = [_]u8{ 0, 0, 0, 0, 2 } ++ "ok".*;
        try rp.writeFrame(.data, h2.proto.flag_end_stream, hf1.hdr.sid, &complete_msg);

        const m1 = (try c1.recvMessage(testing.allocator)).?;
        defer testing.allocator.free(m1);
        try testing.expectEqualStrings("ok", m1);
        try testing.expect((try c1.recvMessage(testing.allocator)) == null);
        const st1 = try c1.finish();
        try testing.expectEqual(status_mod.Code.internal, st1.code);
        try testing.expectEqualStrings("stream ended without trailers", st1.message);

        var c2 = try rp.chan.startRaw("/test.Svc/Truncated", .{});
        defer c2.deinit();
        try c2.closeSend();
        const hf2 = try rp.readUntil(.headers);
        testing.allocator.free(hf2.payload);

        var blk2: testutil.RawPeer.HpackBlock = .{};
        defer blk2.deinit(testing.allocator);
        try blk2.status200(testing.allocator);
        try blk2.literal(testing.allocator, "content-type", "application/grpc");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers, hf2.hdr.sid, blk2.buf.items);
        const partial_msg = [_]u8{ 0, 0, 0, 0, 5, 'a', 'b' };
        try rp.writeFrame(.data, 0, hf2.hdr.sid, &partial_msg);
        var tblk2: testutil.RawPeer.HpackBlock = .{};
        defer tblk2.deinit(testing.allocator);
        try tblk2.literal(testing.allocator, "grpc-status", "0");
        try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, hf2.hdr.sid, tblk2.buf.items);

        try testing.expect((try c2.recvMessage(testing.allocator)) == null);
        const st2 = try c2.finish();
        try testing.expectEqual(status_mod.Code.internal, st2.code);
        try testing.expectEqualStrings("stream ended mid-message", st2.message);
    }
}

test "client-streaming preserves complete response across peer early close RST_STREAM(NO_ERROR)" {
    var rp: testutil.RawPeer = undefined;
    try rp.start(testing.io, testing.allocator);
    defer rp.stop();

    var call = try rp.chan.start(EchoM, .{});
    defer call.deinit();
    try call.send(.{ .text = "chunk-1" });

    const hf = try rp.readUntil(.headers);
    testing.allocator.free(hf.payload);
    const sid = hf.hdr.sid;
    const df = try rp.readUntil(.data);
    testing.allocator.free(df.payload);

    // Server completes the RPC early (200 + message + OK trailers + RST_STREAM(NO_ERROR))
    // before the client calls closeSend().
    var blk: testutil.RawPeer.HpackBlock = .{};
    defer blk.deinit(testing.allocator);
    try blk.status200(testing.allocator);
    try blk.literal(testing.allocator, "content-type", "application/grpc");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers, sid, blk.buf.items);
    const reply_wire = [_]u8{ 0, 0, 0, 0, 4 } ++ "done".*;
    try rp.writeFrame(.data, 0, sid, &reply_wire);
    var tblk: testutil.RawPeer.HpackBlock = .{};
    defer tblk.deinit(testing.allocator);
    try tblk.literal(testing.allocator, "grpc-status", "0");
    try rp.writeFrame(.headers, h2.proto.flag_end_headers | h2.proto.flag_end_stream, sid, tblk.buf.items);
    try rp.writeRst(sid, .no_error);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const got = (try call.recv(arena_state.allocator())).?;
    try testing.expectEqualStrings("done", got.text);
    try testing.expect((try call.recv(arena_state.allocator())) == null);
    try testing.expect((try call.finish()).isOk());
}

test "Channel.cancelStream(streamId) is ABA-safe when zig-http2 recycles *Stream slots" {
    var lb: testutil.Loopback = undefined;
    try lb.start(testing.io, testing.allocator, bidiEchoHandler, null, .{
        .h2 = .{ .stream_pool_cap = 4 },
    });
    defer lb.stop();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Call 1 completes and returns its `*h2.Stream` into `h2c.stream_pool`.
    var old_sid: u31 = 0;
    var first_ptr: *const h2.Stream = undefined;
    {
        var c1 = try lb.chan.start(EchoM, .{});
        defer c1.deinit();
        old_sid = c1.streamId();
        first_ptr = c1.raw.stream;
        try c1.send(.{ .text = "first" });
        try c1.closeSend();
        try testing.expectEqualStrings("first", (try c1.recv(arena)).?.text);
        try testing.expect((try c1.recv(arena)) == null);
        try testing.expect((try c1.finish()).isOk());
    }

    // Call 2 reuses the exact pooled `*h2.Stream` pointer under a new stream ID.
    var c2 = try lb.chan.start(EchoM, .{});
    defer c2.deinit();
    try testing.expectEqual(first_ptr, c2.raw.stream);
    try testing.expect(c2.streamId() != old_sid);

    // Late watchdog cancel targeting `old_sid` is a safe no-op and must NOT abort `c2`.
    lb.chan.cancelStream(old_sid);

    try c2.send(.{ .text = "second" });
    try c2.closeSend();
    try testing.expectEqualStrings("second", (try c2.recv(arena)).?.text);
    try testing.expect((try c2.recv(arena)) == null);
    try testing.expect((try c2.finish()).isOk());
}
