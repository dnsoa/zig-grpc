//! zig-grpc — gRPC client/server on top of zig-http2.
//! Core is bytes-in/bytes-out; message codecs plug in via comptime contracts.

const std = @import("std");
const h2 = @import("zig_http2");

pub const ClientConfig = h2.ClientConfig;
pub const ReadDeadline = h2.ReadDeadline;
pub const StreamPriority = h2.StreamPriority;

const status_mod = @import("status.zig");
pub const Code = status_mod.Code;
pub const Status = status_mod.Status;
/// Maps a transport-level error onto a gRPC code — for callers driving
/// `startRaw`/`RawCall` directly, where there is no Status to read.
pub const codeFromTransportError = status_mod.codeFromTransportError;

const metadata_mod = @import("metadata.zig");
pub const Metadata = metadata_mod.Metadata;

pub const frame = @import("frame.zig");

const codec_mod = @import("codec.zig");
pub const Method = codec_mod.Method;

const server_mod = @import("server.zig");
pub const server = server_mod;

const call_mod = @import("call.zig");
const channel_mod = @import("channel.zig");
pub const CallOptions = call_mod.CallOptions;
pub const RawCall = call_mod.RawCall;
pub const Call = call_mod.Call;
pub const Channel = channel_mod.Channel;

test {
    _ = status_mod;
    _ = metadata_mod;
    _ = frame;
    _ = codec_mod;
    _ = server_mod;
    _ = call_mod;
    _ = channel_mod;
}

test "top-level zig-http2 v0.5.0 transport re-exports match Channel/CallOptions types" {
    if (ClientConfig != h2.ClientConfig) @compileError("ClientConfig must alias h2.ClientConfig");
    if (ReadDeadline != h2.ReadDeadline) @compileError("ReadDeadline must alias h2.ReadDeadline");
    if (StreamPriority != h2.StreamPriority) @compileError("StreamPriority must alias h2.StreamPriority");
}
