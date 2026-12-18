//! Native gRPC status, deadlines, and bidirectional HTTP/2 stream forwarding.
const std = @import("std");
const Io = std.Io;
const h2 = @import("http2.zig");
const http1 = @import("http1.zig");

pub fn checkHealth(allocator: std.mem.Allocator, conn: *http1.Conn, authority: []const u8, service: []const u8, timeout_ms: u32) !bool {
    const io = conn.io;
    const timeout = http1.timeoutMs(timeout_ms);
    var link: h2.Link = undefined;
    try link.init(allocator, conn, timeout_ms, null);
    defer link.deinit();
    try link.start();
    const stream = try link.newStream();
    defer stream.deinit();
    try stream.sendHeaders(&.{
        .{ .name = ":method", .value = "POST" },
        .{ .name = ":scheme", .value = if (conn.transport == null) "http" else "https" },
        .{ .name = ":authority", .value = authority },
        .{ .name = ":path", .value = "/grpc.health.v1.Health/Check" },
        .{ .name = "content-type", .value = "application/grpc" },
        .{ .name = "te", .value = "trailers" },
    }, false);
    var request: [5 + 3 + 255]u8 = @splat(0);
    if (service.len > 255) return false;
    var end: usize = 5;
    if (service.len != 0) {
        request[5] = 0x0a;
        request[6] = @as(u8, @truncate(service.len)) | (if (service.len >= 128) @as(u8, 0x80) else 0);
        end = 7;
        if (service.len >= 128) {
            request[end] = 1;
            end += 1;
        }
        @memcpy(request[end..][0..service.len], service);
        end += service.len;
    }
    std.mem.writeInt(u32, request[1..5], @intCast(end - 5), .big);
    try stream.sendData(request[0..end], true, timeout);
    var reader = try Io.concurrent(io, h2.Link.readLoop, .{&link});
    defer reader.cancel(io);

    const response = (try stream.receiveHeaders(timeout)) orelse return false;
    if (!std.mem.eql(u8, header(response.fields, ":status") orelse "", "200")) return false;
    var body: [7]u8 = undefined;
    var length: usize = 0;
    while (try stream.receiveData(body[length..], timeout)) |part| {
        if (part.len == 0) return false;
        length += part.len;
        try stream.consumed(part.len);
    }
    const trailers = (try stream.receiveHeaders(timeout)) orelse return false;
    return std.mem.eql(u8, header(trailers.fields, "grpc-status") orelse "", "0") and
        std.mem.eql(u8, body[0..length], &.{ 0, 0, 0, 0, 2, 0x08, 0x01 });
}

pub const Status = enum(u8) { unknown = 2, invalid_argument = 3, deadline_exceeded = 4, resource_exhausted = 8, unimplemented = 12, unavailable = 14 };

pub fn isGrpc(media: []const u8) bool {
    const prefix = "application/grpc";
    if (!std.mem.startsWith(u8, media, prefix)) return false;
    return media.len == prefix.len or std.mem.indexOfScalar(u8, "+; ", media[prefix.len]) != null;
}

pub fn deadline(value: []const u8, received_ns: i96) !Io.Clock.Timestamp {
    if (value.len < 2 or value.len > 9) return error.InvalidGrpcTimeout;
    const digits = value[0 .. value.len - 1];
    for (digits) |c| if (!std.ascii.isDigit(c)) return error.InvalidGrpcTimeout;
    const count = std.fmt.parseInt(u32, digits, 10) catch return error.InvalidGrpcTimeout;
    const scale: i96 = switch (value[value.len - 1]) {
        'H' => 3600 * std.time.ns_per_s,
        'M' => 60 * std.time.ns_per_s,
        'S' => std.time.ns_per_s,
        'm' => std.time.ns_per_ms,
        'u' => std.time.ns_per_us,
        'n' => 1,
        else => return error.InvalidGrpcTimeout,
    };
    return .{ .clock = .awake, .raw = .{ .nanoseconds = received_ns + count * scale } };
}

fn remaining(deadline_at: Io.Clock.Timestamp, io: Io, buf: *[9]u8) ![]const u8 {
    const nanos = deadline_at.raw.nanoseconds - Io.Timestamp.now(io, .awake).nanoseconds;
    if (nanos <= 0) return error.Timeout;
    const scales = [_]i96{ 1, std.time.ns_per_us, std.time.ns_per_ms, std.time.ns_per_s, 60 * std.time.ns_per_s, 3600 * std.time.ns_per_s };
    for ("numSMH", scales) |unit, scale| {
        const count = @divTrunc(nanos + scale - 1, scale);
        if (count <= 99_999_999) return std.fmt.bufPrint(buf, "{d}{c}", .{ count, unit });
    }
    unreachable;
}

pub fn sendStatus(stream: *h2.Stream, status: Status) !void {
    var buf: [2]u8 = undefined;
    const value = try std.fmt.bufPrint(&buf, "{d}", .{@backingInt(status)});
    const trailer: h2.Header = .{ .name = "grpc-status", .value = value };
    if (stream.hasSentHeaders()) return stream.sendHeaders(&.{trailer}, true);
    try stream.sendHeaders(&.{
        .{ .name = ":status", .value = "200" },
        .{ .name = "content-type", .value = "application/grpc" },
        trailer,
    }, true);
}

pub fn header(fields: []const h2.Header, name: []const u8) ?[]const u8 {
    for (fields) |field| if (std.mem.eql(u8, field.name, name)) return field.value;
    return null;
}

pub fn forward(client: *h2.Stream, origin_conn: *http1.Conn, initial: h2.HeaderBlock, scheme: []const u8, peer: []const u8, public_scheme: []const u8, idle_ms: u32, deadline_at: ?Io.Clock.Timestamp, native_grpc: bool) !u16 {
    const io = origin_conn.io;
    var link: h2.Link = undefined;
    try link.init(client.link.allocator, origin_conn, idle_ms, null);
    defer link.deinit();
    try link.start();
    const origin = try link.newStream();
    defer origin.deinit();
    var reader = try Io.concurrent(io, h2.Link.readLoop, .{&link});
    defer reader.cancel(io);
    return forwardStream(client, origin, initial, scheme, peer, public_scheme, idle_ms, deadline_at, native_grpc);
}

/// Forwards one client exchange onto a stream of a shared origin session.
pub fn forwardStream(client: *h2.Stream, origin: *h2.Stream, initial: h2.HeaderBlock, scheme: []const u8, peer: []const u8, public_scheme: []const u8, idle_ms: u32, deadline_at: ?Io.Clock.Timestamp, native_grpc: bool) !u16 {
    const io = origin.link.conn.io;
    const timeout: Io.Timeout = if (deadline_at) |value| .{ .deadline = value } else http1.timeoutMs(idle_ms);

    var fields: [128]h2.Header = undefined;
    var count: usize = 0;
    var timeout_buf: [9]u8 = undefined;
    for (initial.fields) |field| {
        if (std.mem.startsWith(u8, field.name, "x-forwarded-")) continue;
        if (count == fields.len - 2) return error.HeaderLimit;
        fields[count] = field;
        if (std.mem.eql(u8, field.name, ":scheme")) fields[count].value = scheme;
        if (deadline_at) |value| {
            if (std.mem.eql(u8, field.name, "grpc-timeout")) fields[count].value = try remaining(value, io, &timeout_buf);
        }
        count += 1;
    }
    fields[count] = .{ .name = "x-forwarded-for", .value = peer };
    fields[count + 1] = .{ .name = "x-forwarded-proto", .value = public_scheme };

    var cancellation = try Io.concurrent(io, propagateCancel, .{ client, origin });
    defer cancellation.cancel(io);
    try origin.sendHeaders(fields[0 .. count + 2], initial.end);
    var up = if (!initial.end) try Io.concurrent(io, upload, .{ client, origin, timeout }) else null;
    defer if (up) |*task| task.cancel(io);

    var status: u16 = 200;
    while (true) {
        const first = (try origin.receiveHeaders(timeout)) orelse return error.NoUpstreamHeaders;
        status = try std.fmt.parseInt(u16, header(first.fields, ":status") orelse return error.NoUpstreamStatus, 10);
        try client.sendHeaders(first.fields, first.end);
        if (first.end) return status;
        if (status >= 200) break;
    }
    var buf: [16 * 1024]u8 = undefined;
    while (try origin.receiveData(&buf, timeout)) |bytes| {
        try client.sendData(bytes, false, timeout);
        try origin.consumed(bytes.len);
    }
    if (try origin.receiveHeaders(timeout)) |trailers| {
        try client.sendHeaders(trailers.fields, true);
    } else if (native_grpc) {
        try sendStatus(client, .unknown);
    } else {
        try client.sendData("", true, timeout);
    }
    return status;
}

fn propagateCancel(client: *h2.Stream, origin: *h2.Stream) void {
    client.waitForCancel() catch return;
    origin.reset(.cancel);
}

fn upload(client: *h2.Stream, origin: *h2.Stream, timeout: Io.Timeout) void {
    pump(client, origin, timeout) catch origin.reset(.cancel);
}

fn pump(client: *h2.Stream, origin: *h2.Stream, timeout: Io.Timeout) !void {
    var buf: [16 * 1024]u8 = undefined;
    while (try client.receiveData(&buf, timeout)) |bytes| {
        try origin.sendData(bytes, false, timeout);
        try client.consumed(bytes.len);
    }
    if (try client.receiveHeaders(timeout)) |trailers| {
        try origin.sendHeaders(trailers.fields, true);
    } else {
        try origin.sendData("", true, timeout);
    }
}
