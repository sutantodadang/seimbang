//! Adapts one HTTP/2 exchange to an HTTP/1.1 origin.
const std = @import("std");
const Io = std.Io;
const http1 = @import("http1.zig");
const http2 = @import("http2.zig");
const config = @import("config.zig");

pub fn forward(client: *http2.Stream, origin: *http1.Conn, initial: http2.HeaderBlock, method: []const u8, target: []const u8, authority: []const u8, peer: []const u8, scheme: []const u8, request_modifier: ?config.HeaderModifier, response_modifier: ?config.HeaderModifier, timeout: Io.Timeout) !u16 {
    var arena: std.heap.ArenaAllocator = .init(client.link.allocator);
    defer arena.deinit();
    var headers: [http1.max_headers]http1.Header = undefined;
    var count: usize = 1;
    var has_length = false;
    headers[0] = .{ .name = "host", .value = authority };
    for (initial.fields) |field| {
        if (field.name[0] == ':' or std.mem.eql(u8, field.name, "host")) continue;
        if (std.mem.eql(u8, field.name, "content-length")) has_length = true;
        if (count == headers.len) return error.HeaderLimit;
        headers[count] = .{ .name = field.name, .value = field.value };
        count += 1;
    }
    const chunked = !has_length and !initial.end;
    if (chunked) {
        if (count == headers.len) return error.HeaderLimit;
        headers[count] = .{ .name = "transfer-encoding", .value = "chunked" };
        count += 1;
    }
    const request_headers = if (request_modifier) |modifier|
        try http1.applyHeaderModifier(arena.allocator(), headers[0..count], modifier)
    else
        headers[0..count];
    var cancellation = try Io.concurrent(origin.io, closeOnCancel, .{ client, origin });
    defer cancellation.cancel(origin.io);
    try http1.writeRequestHead(origin, method, target, request_headers, peer, scheme, null, timeout);
    var upload = if (!initial.end) try Io.concurrent(origin.io, uploadRequest, .{ client, origin, chunked, timeout }) else null;
    defer if (upload) |*task| task.cancel(origin.io);

    while (true) {
        const response = try origin.readResponse(timeout);
        if (response.status == 101) return error.UnsupportedUpgrade;
        const final = response.status >= 200;
        const no_body = final and (std.mem.eql(u8, method, "HEAD") or response.status == 204 or response.status == 304);
        const ended = no_body or (final and response.content_length == 0);
        try responseHeaders(client, response, response_modifier, ended);
        if (!final) continue;
        if (ended) return response.status;
        if (response.chunked) {
            try sendChunks(origin, client, timeout);
        } else if (response.content_length) |length| {
            try sendExact(origin, client, length, timeout);
            try client.sendData("", true, timeout);
        } else {
            while (try origin.next(timeout)) |bytes| {
                try client.sendData(bytes, false, timeout);
                origin.consume(bytes.len);
            }
            try client.sendData("", true, timeout);
        }
        return response.status;
    }
}

fn closeOnCancel(client: *http2.Stream, origin: *http1.Conn) void {
    client.waitForCancel() catch return;
    origin.stream.shutdown(origin.io, .both) catch {};
}

fn uploadRequest(client: *http2.Stream, origin: *http1.Conn, chunked: bool, timeout: Io.Timeout) void {
    sendRequestData(client, origin, chunked, timeout) catch {
        origin.stream.shutdown(origin.io, .both) catch {};
    };
}

fn sendRequestData(client: *http2.Stream, origin: *http1.Conn, chunked: bool, timeout: Io.Timeout) !void {
    var buf: [16 * 1024]u8 = undefined;
    while (try client.receiveData(&buf, timeout)) |data| {
        if (chunked) try origin.writeFmt(timeout, "{x}\r\n", .{data.len});
        try origin.writeAll(&.{data}, timeout);
        if (chunked) try origin.writeAll(&.{"\r\n"}, timeout);
        try client.consumed(data.len);
    }
    if (chunked) {
        try origin.writeAll(&.{"0\r\n"}, timeout);
        if (try client.receiveHeaders(timeout)) |trailers| {
            for (trailers.fields) |field| {
                try origin.writeFmt(timeout, "{s}: {s}\r\n", .{ field.name, field.value });
            }
        }
        try origin.writeAll(&.{"\r\n"}, timeout);
    }
}

fn responseHeaders(client: *http2.Stream, response: http1.Response, modifier: ?config.HeaderModifier, end: bool) !void {
    var arena: std.heap.ArenaAllocator = .init(client.link.allocator);
    defer arena.deinit();
    var fields: [http1.max_headers + 1]http2.Header = undefined;
    var status: [3]u8 = undefined;
    fields[0] = .{ .name = ":status", .value = try std.fmt.bufPrint(&status, "{d:0>3}", .{response.status}) };
    var count: usize = 1;
    const modified = if (modifier) |value| try http1.applyHeaderModifier(arena.allocator(), response.headers, value) else response.headers;
    for (modified) |field| {
        if (http1.hopByHop(field.name) or std.ascii.eqlIgnoreCase(field.name, "transfer-encoding")) continue;
        for (response.headers) |connection| {
            if (std.ascii.eqlIgnoreCase(connection.name, "connection") and http1.hasToken(connection.value, field.name)) break;
        } else {
            fields[count] = .{ .name = try std.ascii.allocLowerString(arena.allocator(), field.name), .value = field.value };
            count += 1;
        }
    }
    try client.sendHeaders(fields[0..count], end);
}

fn sendExact(origin: *http1.Conn, client: *http2.Stream, length: u64, timeout: Io.Timeout) !void {
    var left = length;
    while (left != 0) {
        const bytes = (try origin.next(timeout)) orelse return error.IncompleteResponse;
        const len: usize = @intCast(@min(left, bytes.len));
        try client.sendData(bytes[0..len], false, timeout);
        origin.consume(len);
        left -= len;
    }
}

fn sendChunks(origin: *http1.Conn, client: *http2.Stream, timeout: Io.Timeout) !void {
    while (true) {
        const line = (try origin.readLine(timeout)) orelse return error.IncompleteResponse;
        const end = std.mem.indexOfScalar(u8, line, ';') orelse line.len;
        const len = try std.fmt.parseInt(u64, line[0..end], 16);
        if (len == 0) break;
        try sendExact(origin, client, len, timeout);
        const delimiter = (try origin.readLine(timeout)) orelse return error.IncompleteResponse;
        if (delimiter.len != 0) return error.InvalidChunk;
    }
    var arena: std.heap.ArenaAllocator = .init(client.link.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fields: [http1.max_headers]http2.Header = undefined;
    var count: usize = 0;
    var header_bytes: usize = 0;
    while (true) {
        const line = (try origin.readLine(timeout)) orelse return error.IncompleteResponse;
        if (line.len == 0) break;
        if (count == fields.len or line.len > 16 * 1024 - header_bytes) return error.HeaderLimit;
        header_bytes += line.len;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.InvalidResponseTrailer;
        const name = line[0..colon];
        if (!http1.isToken(name)) return error.InvalidResponseTrailer;
        if (http1.hopByHop(name) or std.ascii.eqlIgnoreCase(name, "content-length") or std.ascii.eqlIgnoreCase(name, "transfer-encoding")) continue;
        fields[count] = .{
            .name = try std.ascii.allocLowerString(a, name),
            .value = try a.dupe(u8, std.mem.trim(u8, line[colon + 1 ..], " \t")),
        };
        count += 1;
    }
    if (count == 0) try client.sendData("", true, timeout) else try client.sendHeaders(fields[0..count], true);
}
