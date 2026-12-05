//! gRPC status codes (spec: 0–16) and the mappings from HTTP semantics.

const std = @import("std");

pub const Code = enum(u8) {
    ok = 0,
    cancelled = 1,
    unknown = 2,
    invalid_argument = 3,
    deadline_exceeded = 4,
    not_found = 5,
    already_exists = 6,
    permission_denied = 7,
    resource_exhausted = 8,
    failed_precondition = 9,
    aborted = 10,
    out_of_range = 11,
    unimplemented = 12,
    internal = 13,
    unavailable = 14,
    data_loss = 15,
    unauthenticated = 16,
};

pub const Status = struct {
    code: Code,
    message: []const u8 = "",

    pub const ok: Status = .{ .code = .ok };

    pub fn isOk(self: Status) bool {
        return self.code == .ok;
    }
};

/// Parses a `grpc-status` trailer value (`1*DIGIT`). Unparseable or
/// out-of-range values become `unknown` — the caller cannot do better.
pub fn codeFromGrpcStatus(value: []const u8) Code {
    if (value.len == 0) return .unknown;
    for (value) |ch| {
        if (!std.ascii.isDigit(ch)) return .unknown;
    }
    const n = std.fmt.parseUnsigned(u8, value, 10) catch return .unknown;
    if (n > 16) return .unknown;
    return @fromBackingInt(n);
}

/// gRPC spec mapping for a non-200 `:status` when the response carries no
/// `grpc-status` (e.g. a proxy answered instead of a gRPC server).
pub fn codeFromHttpStatus(http_status: u16) Code {
    return switch (http_status) {
        400 => .internal,
        401 => .unauthenticated,
        403 => .permission_denied,
        404 => .unimplemented,
        429, 502, 503, 504 => .unavailable,
        else => .unknown,
    };
}

/// gRPC spec mapping for an HTTP/2 RST_STREAM error code. Codes not in the
/// spec table map to `internal`.
pub fn codeFromH2Error(code: u32) Code {
    return switch (code) {
        0x7 => .unavailable, // REFUSED_STREAM: not processed, safe to retry
        0x8 => .cancelled, // CANCEL
        0xb => .resource_exhausted, // ENHANCE_YOUR_CALM
        0xc => .permission_denied, // INADEQUATE_SECURITY
        else => .internal,
    };
}

/// Maps a transport-level Zig error — the kind `Channel.startRaw`/`send`/
/// `recvMessage` surface when the RPC never got far enough to carry a real
/// `grpc-status` — onto a gRPC code.
///
/// The point is retryability. A caller's first question about a failed RPC is
/// whether retrying is safe, and that answer is a code, not an error name:
/// `GoingAway`/`ConnectionClosed`/`StreamIdsExhausted`/`WriteFailed` all mean
/// "this connection is done, a fresh one will work" (`unavailable`), while
/// `HeadersTooLarge` means the request itself will never fit. Note that
/// `WriteFailed => .unavailable` is strictly for transport-path write failures
/// after `zig-http2` has already marked the connection dead (not arbitrary
/// local `std.Io.Writer` failures).
///
/// Only for errors with no status of their own — a `RawCall` that already
/// mapped one (via `codeFromH2Error`, `codeFromHttpStatus`, or the trailers)
/// carries the better answer, so prefer `stat` when it is set.
pub fn codeFromTransportError(err: anyerror) Code {
    return switch (err) {
        // The connection is going away or gone; a new one is safe to retry on.
        // Zig 0.17 converges EPIPE/ECONNRESET on the write path to WriteFailed,
        // and zig-http2 marks the connection dead immediately on write failure
        // or outbound write_timeout_ms expiry (Timeout).
        error.ConnectionClosed,
        error.GoingAway,
        error.StreamIdsExhausted,
        error.WriteFailed,
        error.Timeout,
        => .unavailable,
        // Deliberately NOT `unavailable`. zig-http2's send path returns
        // StreamReset for two different things: a peer RST (whose error code
        // never reaches us here) and a local `cancel()` — `abortLocal` sets the
        // same `aborted` flag the reader surfaces as StreamCancelled. Telling a
        // caller to retry on a fresh connection would be wrong for the cancel
        // case and a guess for the RST case, where REFUSED_STREAM, CANCEL and
        // INTERNAL_ERROR all collapse into this one error. Whenever the reader
        // actually saw the RST, `RawCall.stat` has the real code via
        // `codeFromH2Error`, and `recordFailure` prefers it over this fallback.
        error.StreamReset => .unknown,
        error.StreamClosed => .failed_precondition,
        error.StreamCancelled => .cancelled,
        error.DeadlineExceeded => .deadline_exceeded,
        // Too big or out of local/connection capacity — retrying unchanged on
        // the same node/pool slot will not help without backoff or spillover.
        error.MessageTooLarge,
        error.HeadersTooLarge,
        error.OutOfMemory,
        error.SystemResources,
        error.ConcurrencyUnavailable,
        error.ConcurrencyLimitReached,
        => .resource_exhausted,
        // Caller-supplied metadata, options, stream ID, or outbound HTTP/2
        // headers (zig-http2 InvalidHeader) refused before reaching the wire.
        error.AuthorityRequired,
        error.InvalidStreamId,
        error.ReservedMetadataName,
        error.InvalidMetadataName,
        error.InvalidMetadataValue,
        error.InvalidHeader,
        => .invalid_argument,
        error.CompressedUnsupported, error.MalformedFrame => .internal,
        else => .unknown,
    };
}

/// Percent-decodes a `grpc-message` value. Invalid escapes pass through
/// verbatim — the spec forbids failing on them.
pub fn percentDecode(arena: std.mem.Allocator, s: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.ensureTotalCapacity(arena, s.len);
    var i: usize = 0;
    while (i < s.len) {
        if (s[i] == '%' and i + 2 < s.len) {
            const hi = std.fmt.charToDigit(s[i + 1], 16) catch {
                try out.append(arena, s[i]);
                i += 1;
                continue;
            };
            const lo = std.fmt.charToDigit(s[i + 2], 16) catch {
                try out.append(arena, s[i]);
                i += 1;
                continue;
            };
            try out.append(arena, @as(u8, @intCast(hi * 16 + lo)));
            i += 3;
        } else {
            try out.append(arena, s[i]);
            i += 1;
        }
    }
    return out.items;
}

const testing = std.testing;

test "codeFromGrpcStatus parses valid, falls back to unknown" {
    try testing.expectEqual(Code.ok, codeFromGrpcStatus("0"));
    try testing.expectEqual(Code.not_found, codeFromGrpcStatus("5"));
    try testing.expectEqual(Code.unauthenticated, codeFromGrpcStatus("16"));
    try testing.expectEqual(Code.unknown, codeFromGrpcStatus("17"));
    try testing.expectEqual(Code.unknown, codeFromGrpcStatus("abc"));
    try testing.expectEqual(Code.unknown, codeFromGrpcStatus(""));
    try testing.expectEqual(Code.unknown, codeFromGrpcStatus("+0"));
    try testing.expectEqual(Code.unknown, codeFromGrpcStatus("-1"));
    try testing.expectEqual(Code.unknown, codeFromGrpcStatus("1_2"));
    try testing.expectEqual(Code.unknown, codeFromGrpcStatus(" 0"));
}

test "codeFromHttpStatus follows the spec table" {
    try testing.expectEqual(Code.internal, codeFromHttpStatus(400));
    try testing.expectEqual(Code.unauthenticated, codeFromHttpStatus(401));
    try testing.expectEqual(Code.permission_denied, codeFromHttpStatus(403));
    try testing.expectEqual(Code.unimplemented, codeFromHttpStatus(404));
    try testing.expectEqual(Code.unavailable, codeFromHttpStatus(429));
    try testing.expectEqual(Code.unavailable, codeFromHttpStatus(502));
    try testing.expectEqual(Code.unavailable, codeFromHttpStatus(503));
    try testing.expectEqual(Code.unavailable, codeFromHttpStatus(504));
    try testing.expectEqual(Code.unknown, codeFromHttpStatus(418));
}

test "codeFromH2Error follows the spec table" {
    try testing.expectEqual(Code.unavailable, codeFromH2Error(0x7)); // REFUSED_STREAM
    try testing.expectEqual(Code.cancelled, codeFromH2Error(0x8)); // CANCEL
    try testing.expectEqual(Code.resource_exhausted, codeFromH2Error(0xb)); // ENHANCE_YOUR_CALM
    try testing.expectEqual(Code.permission_denied, codeFromH2Error(0xc)); // INADEQUATE_SECURITY
    try testing.expectEqual(Code.internal, codeFromH2Error(0x0));
    try testing.expectEqual(Code.internal, codeFromH2Error(0x2));
    try testing.expectEqual(Code.internal, codeFromH2Error(0xff));
}

test "percentDecode handles valid, invalid, and plain strings" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    try testing.expectEqualStrings("hello world", try percentDecode(arena, "hello%20world"));
    try testing.expectEqualStrings("plain", try percentDecode(arena, "plain"));
    // 非法转义原样透传(规范:decode 不得失败)
    try testing.expectEqualStrings("bad%zz", try percentDecode(arena, "bad%zz"));
    try testing.expectEqualStrings("tail%2", try percentDecode(arena, "tail%2"));
    try testing.expectEqualStrings("\xe4\xb8\xad", try percentDecode(arena, "%E4%B8%AD"));
}

test "codeFromTransportError separates retryable from terminal" {
    // The whole point: these four mean "this connection is done, a fresh one
    // will work", which a caller can only act on as a code.
    try testing.expectEqual(Code.unavailable, codeFromTransportError(error.ConnectionClosed));
    try testing.expectEqual(Code.unavailable, codeFromTransportError(error.GoingAway));
    try testing.expectEqual(Code.unavailable, codeFromTransportError(error.StreamIdsExhausted));
    try testing.expectEqual(Code.unavailable, codeFromTransportError(error.WriteFailed));
    try testing.expectEqual(Code.unavailable, codeFromTransportError(error.Timeout));
    // These will not get better on retry without changing inputs or capacity.
    try testing.expectEqual(Code.resource_exhausted, codeFromTransportError(error.HeadersTooLarge));
    try testing.expectEqual(Code.resource_exhausted, codeFromTransportError(error.MessageTooLarge));
    try testing.expectEqual(Code.resource_exhausted, codeFromTransportError(error.SystemResources));
    try testing.expectEqual(Code.resource_exhausted, codeFromTransportError(error.ConcurrencyUnavailable));
    try testing.expectEqual(Code.resource_exhausted, codeFromTransportError(error.ConcurrencyLimitReached));
    try testing.expectEqual(Code.invalid_argument, codeFromTransportError(error.AuthorityRequired));
    try testing.expectEqual(Code.invalid_argument, codeFromTransportError(error.InvalidStreamId));
    try testing.expectEqual(Code.invalid_argument, codeFromTransportError(error.InvalidMetadataValue));
    try testing.expectEqual(Code.invalid_argument, codeFromTransportError(error.InvalidHeader));
    try testing.expectEqual(Code.failed_precondition, codeFromTransportError(error.StreamClosed));
    try testing.expectEqual(Code.cancelled, codeFromTransportError(error.StreamCancelled));
    try testing.expectEqual(Code.deadline_exceeded, codeFromTransportError(error.DeadlineExceeded));
    try testing.expectEqual(Code.unknown, codeFromTransportError(error.SomethingNobodyMapped));
}
