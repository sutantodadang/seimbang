//! HTTP/1.1 framing: bounded header parsing, body streaming, and hop-by-hop rules.
const std = @import("std");
const tls = @import("tls.zig");
const config = @import("config.zig");
const Io = std.Io;
const net = Io.net;
const builtin = @import("builtin");

/// The Threaded backend does not implement timed network operations on
/// Windows; runtime deadline tests therefore run on Linux.
pub fn effectiveTimeout(timeout: Io.Timeout) Io.Timeout {
    return if (builtin.os.tag == .windows) .none else timeout;
}

pub const max_head_bytes: usize = 16 * 1024;
pub const max_headers: usize = 64;
pub const buffer_bytes: usize = 16 * 1024;

pub const Error = error{
    Malformed,
    HeaderTooLarge,
    TooManyHeaders,
    Timeout,
    ReadFailed,
    WriteFailed,
};

pub const Version = enum { http10, http11 };

pub const Header = struct {
    name: []const u8,
    value: []const u8,
};

pub fn applyHeaderModifier(allocator: std.mem.Allocator, input: []const Header, modifier: config.HeaderModifier) ![]Header {
    var output: std.ArrayList(Header) = .empty;
    errdefer output.deinit(allocator);
    for (input) |header| try appendHeader(allocator, &output, header);
    for (modifier.set) |header| {
        removeHeader(&output, header.name);
        try appendHeader(allocator, &output, .{ .name = header.name, .value = header.value });
    }
    for (modifier.add) |header| {
        var existing: ?usize = null;
        for (output.items, 0..) |current, index| if (std.ascii.eqlIgnoreCase(current.name, header.name)) {
            existing = index;
            break;
        };
        if (existing) |index| {
            output.items[index].value = try std.fmt.allocPrint(allocator, "{s},{s}", .{ output.items[index].value, header.value });
        } else {
            try appendHeader(allocator, &output, .{ .name = header.name, .value = header.value });
        }
    }
    for (modifier.remove) |name| removeHeader(&output, name);
    return try output.toOwnedSlice(allocator);
}

fn appendHeader(allocator: std.mem.Allocator, headers: *std.ArrayList(Header), header: Header) !void {
    if (headers.items.len == max_headers) return error.HeaderLimit;
    try headers.append(allocator, header);
}

fn removeHeader(headers: *std.ArrayList(Header), name: []const u8) void {
    var index: usize = 0;
    while (index < headers.items.len) {
        if (std.ascii.eqlIgnoreCase(headers.items[index].name, name)) {
            _ = headers.orderedRemove(index);
        } else {
            index += 1;
        }
    }
}

pub const Request = struct {
    method: []const u8,
    target: []const u8,
    path: []const u8,
    query: []const u8,
    version: Version,
    headers: []const Header,
    host: []const u8,
    content_length: ?u64,
    chunked: bool,
    keep_alive: bool,
    upgrade: ?[]const u8,
};

pub const Response = struct {
    status: u16,
    status_line: []const u8,
    headers: []const Header,
    content_length: ?u64,
    chunked: bool,
    keep_alive: bool,
    upgrade: bool,
};

/// One buffered TCP connection. The same type carries client and upstream sides.
pub const Conn = struct {
    io: Io,
    stream: net.Stream,
    transport: ?*tls.Transport = null,
    buf: [buffer_bytes]u8 = undefined,
    pos: usize = 0,
    end: usize = 0,
    head: [max_head_bytes]u8 = undefined,
    headers: [max_headers]Header = undefined,

    pub fn init(io: Io, stream: net.Stream) Conn {
        return .{ .io = io, .stream = stream };
    }

    pub fn close(self: *Conn) void {
        if (self.transport) |transport| transport.deinit();
        self.stream.close(self.io);
    }

    fn readSome(self: *Conn, timeout: Io.Timeout) Error!?usize {
        if (self.pos < self.end) {
            if (self.pos == 0 and self.end == self.buf.len) return error.HeaderTooLarge;
            std.mem.copyForwards(u8, self.buf[0 .. self.end - self.pos], self.buf[self.pos..self.end]);
            self.end -= self.pos;
            self.pos = 0;
        } else {
            self.pos = 0;
            self.end = 0;
        }
        if (self.transport) |transport| {
            const count = transport.read(self.buf[self.end..], timeout) catch |err| return switch (err) {
                error.Timeout => error.Timeout,
                else => error.ReadFailed,
            };
            if (count == 0) return null;
            self.end += count;
            return count;
        }
        var iovecs = [1][]u8{self.buf[self.end..]};
        const result = self.io.operateTimeout(.{ .net_read = .{
            .socket_handle = self.stream.socket.handle,
            .data = &iovecs,
        } }, effectiveTimeout(timeout)) catch |err| switch (err) {
            error.Timeout => return error.Timeout,
            else => return error.ReadFailed,
        };
        const read = result.net_read catch return error.ReadFailed;
        if (read.data_len == 0) return null;
        self.end += read.data_len;
        return read.data_len;
    }

    /// Buffered bytes not yet consumed.
    pub fn buffered(self: *const Conn) []const u8 {
        return self.buf[self.pos..self.end];
    }

    /// Peek for a protocol preface without consuming bytes needed by its parser.
    pub fn matchesPrefix(self: *Conn, prefix: []const u8, timeout: Io.Timeout) Error!bool {
        while (true) {
            const avail = self.buffered();
            const compared = @min(avail.len, prefix.len);
            if (!std.mem.eql(u8, avail[0..compared], prefix[0..compared])) return false;
            if (avail.len >= prefix.len) return true;
            if (try self.readSome(timeout) == null) return false;
        }
    }

    pub fn consume(self: *Conn, n: usize) void {
        self.pos += n;
    }

    /// Next available bytes, filling the buffer when empty. Null means EOF.
    pub fn next(self: *Conn, timeout: Io.Timeout) Error!?[]const u8 {
        while (self.pos == self.end) {
            if (try self.readSome(timeout) == null) return null;
        }
        return self.buffered();
    }

    pub fn readLine(self: *Conn, timeout: Io.Timeout) Error!?[]const u8 {
        while (true) {
            const avail = self.buffered();
            if (std.mem.indexOf(u8, avail, "\r\n")) |rel| {
                const line = avail[0..rel];
                self.pos += rel + 2;
                return line;
            }
            if (avail.len > 1024) return error.Malformed;
            if (try self.readSome(timeout) == null) {
                return if (self.pos == self.end) null else error.Malformed;
            }
        }
    }

    pub fn writeAll(self: *Conn, parts: []const []const u8, timeout: Io.Timeout) Error!void {
        if (self.transport) |transport| {
            for (parts) |part| transport.writeAll(part, timeout) catch |err| return switch (err) {
                error.Timeout => error.Timeout,
                else => error.WriteFailed,
            };
            return;
        }
        for (parts) |part| {
            var remaining = part;
            while (remaining.len > 0) {
                const result = self.io.operateTimeout(.{ .net_write = .{
                    .socket_handle = self.stream.socket.handle,
                    .data = &.{remaining},
                } }, effectiveTimeout(timeout)) catch |err| switch (err) {
                    error.Timeout => return error.Timeout,
                    else => return error.WriteFailed,
                };
                const written = result.net_write catch return error.WriteFailed;
                if (written == 0) return error.WriteFailed;
                remaining = remaining[written..];
            }
        }
    }

    pub fn writeFmt(self: *Conn, timeout: Io.Timeout, comptime fmt: []const u8, args: anytype) Error!void {
        var buf: [4096]u8 = undefined;
        var w = Io.Writer.fixed(&buf);
        w.print(fmt, args) catch return error.Malformed;
        try self.writeAll(&.{buf[0..w.end]}, timeout);
    }

    fn readHead(self: *Conn, timeout: Io.Timeout) Error!?[]const u8 {
        while (true) {
            const avail = self.buffered();
            if (avail.len > max_head_bytes) return error.HeaderTooLarge;
            // Always scan the whole buffer: a delimiter can straddle reads.
            if (std.mem.indexOf(u8, avail, "\r\n\r\n")) |head_len| {
                if (head_len + 4 > max_head_bytes) return error.HeaderTooLarge;
                @memcpy(self.head[0..head_len], avail[0..head_len]);
                self.pos += head_len + 4;
                return self.head[0..head_len];
            }
            if (try self.readSome(timeout) == null) {
                return if (self.pos == self.end) null else error.Malformed;
            }
        }
    }

    /// Splits and validates the head, returning the first line and header count.
    fn splitHead(self: *Conn, head: []const u8) Error!struct { first: []const u8, count: usize } {
        if (std.mem.indexOfScalar(u8, head, 0) != null) return error.Malformed;
        var i: usize = 0;
        while (i < head.len) : (i += 1) {
            if (head[i] == '\n' and (i == 0 or head[i - 1] != '\r')) return error.Malformed;
            if (head[i] == '\r' and (i + 1 >= head.len or head[i + 1] != '\n')) return error.Malformed;
        }
        const first_end = std.mem.indexOf(u8, head, "\r\n") orelse head.len;
        const first = head[0..first_end];
        const rest = if (first_end == head.len) "" else head[first_end + 2 ..];
        var count: usize = 0;
        var it = std.mem.splitSequence(u8, rest, "\r\n");
        while (it.next()) |line| {
            if (line.len == 0) continue;
            if (line[0] == ' ' or line[0] == '\t') return error.Malformed;
            const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.Malformed;
            const name = line[0..colon];
            if (!isToken(name)) return error.Malformed;
            if (count == max_headers) return error.TooManyHeaders;
            self.headers[count] = .{
                .name = name,
                .value = std.mem.trim(u8, line[colon + 1 ..], " \t"),
            };
            count += 1;
        }
        return .{ .first = first, .count = count };
    }

    fn header(self: *const Conn, count: usize, name: []const u8) ?[]const u8 {
        for (self.headers[0..count]) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, name)) return h.value;
        }
        return null;
    }

    fn headerCount(self: *const Conn, count: usize, name: []const u8) usize {
        var n: usize = 0;
        for (self.headers[0..count]) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, name)) n += 1;
        }
        return n;
    }

    pub fn readRequest(self: *Conn, timeout: Io.Timeout) Error!?Request {
        const head = (try self.readHead(timeout)) orelse return null;
        const split = try self.splitHead(head);
        const count = split.count;

        var first_it = std.mem.splitScalar(u8, split.first, ' ');
        const method = first_it.next() orelse return error.Malformed;
        const target = first_it.next() orelse return error.Malformed;
        const version_text = first_it.next() orelse return error.Malformed;
        if (first_it.next() != null) return error.Malformed;
        if (!isToken(method)) return error.Malformed;
        if (target.len == 0 or target[0] != '/') return error.Malformed;
        const version: Version = if (std.mem.eql(u8, version_text, "HTTP/1.1"))
            .http11
        else if (std.mem.eql(u8, version_text, "HTTP/1.0"))
            .http10
        else
            return error.Malformed;

        const host = self.header(count, "host") orelse {
            if (version == .http11) return error.Malformed;
            return error.Malformed;
        };
        if (self.headerCount(count, "host") > 1) return error.Malformed;

        var content_length: ?u64 = null;
        if (self.header(count, "content-length")) |value| {
            if (self.headerCount(count, "content-length") > 1) return error.Malformed;
            content_length = std.fmt.parseInt(u64, value, 10) catch return error.Malformed;
        }
        var chunked = false;
        if (self.header(count, "transfer-encoding")) |value| {
            if (!std.ascii.eqlIgnoreCase(value, "chunked")) return error.Malformed;
            if (content_length != null) return error.Malformed;
            chunked = true;
        }

        const connection = self.header(count, "connection") orelse "";
        const close_token = hasToken(connection, "close");
        const keep = hasToken(connection, "keep-alive");
        const keep_alive = if (version == .http11) !close_token else keep;
        const upgrade_value = self.header(count, "upgrade");

        var path = target;
        var query: []const u8 = "";
        if (std.mem.indexOfScalar(u8, target, '?')) |q| {
            path = target[0..q];
            query = target[q + 1 ..];
        }

        return .{
            .method = method,
            .target = target,
            .path = path,
            .query = query,
            .version = version,
            .headers = self.headers[0..count],
            .host = host,
            .content_length = content_length,
            .chunked = chunked,
            .keep_alive = keep_alive,
            .upgrade = upgrade_value,
        };
    }

    pub fn readResponse(self: *Conn, timeout: Io.Timeout) Error!Response {
        const head = (try self.readHead(timeout)) orelse return error.Malformed;
        const split = try self.splitHead(head);
        const count = split.count;

        const first = split.first;
        var status_it = std.mem.splitScalar(u8, first, ' ');
        const version = status_it.next() orelse return error.Malformed;
        const status_text = status_it.next() orelse return error.Malformed;
        const http11 = std.mem.eql(u8, version, "HTTP/1.1");
        if (!http11 and !std.mem.eql(u8, version, "HTTP/1.0")) return error.Malformed;
        if (status_text.len != 3) return error.Malformed;
        const status = std.fmt.parseInt(u16, status_text, 10) catch return error.Malformed;

        var content_length: ?u64 = null;
        if (self.header(count, "content-length")) |value| {
            if (self.headerCount(count, "content-length") > 1) return error.Malformed;
            content_length = std.fmt.parseInt(u64, value, 10) catch return error.Malformed;
        }
        const chunked = if (self.header(count, "transfer-encoding")) |value|
            std.ascii.eqlIgnoreCase(value, "chunked")
        else
            false;
        if (chunked and content_length != null) return error.Malformed;

        const connection = self.header(count, "connection") orelse "";
        const keep_alive = status != 101 and !hasToken(connection, "close") and (http11 or hasToken(connection, "keep-alive"));
        return .{
            .status = status,
            .status_line = first,
            .headers = self.headers[0..count],
            .content_length = content_length,
            .chunked = chunked,
            .keep_alive = keep_alive,
            .upgrade = status == 101,
        };
    }

    /// Forwards exactly `n` body bytes; used for Content-Length.
    pub fn pumpExact(self: *Conn, dst: *Conn, n: u64, timeout: Io.Timeout) Error!void {
        var remaining = n;
        while (remaining > 0) {
            const chunk = (try self.next(timeout)) orelse return error.Malformed;
            const take: usize = @intCast(@min(remaining, chunk.len));
            try dst.writeAll(&.{chunk[0..take]}, timeout);
            self.consume(take);
            remaining -= take;
        }
    }

    /// Forwards a chunked body verbatim, including trailers.
    pub fn pumpChunked(self: *Conn, dst: *Conn, timeout: Io.Timeout) Error!void {
        while (true) {
            const line = (try self.readLine(timeout)) orelse return error.Malformed;
            try dst.writeAll(&.{ line, "\r\n" }, timeout);
            const semi = std.mem.indexOfScalar(u8, line, ';') orelse line.len;
            const size = std.fmt.parseInt(usize, std.mem.trim(u8, line[0..semi], " \t"), 16) catch return error.Malformed;
            if (size == 0) {
                while (true) {
                    const trailer = (try self.readLine(timeout)) orelse return error.Malformed;
                    try dst.writeAll(&.{ trailer, "\r\n" }, timeout);
                    if (trailer.len == 0) return;
                }
            }
            try self.pumpExact(dst, size, timeout);
            const crlf = (try self.next(timeout)) orelse return error.Malformed;
            if (crlf.len < 2 or !std.mem.eql(u8, crlf[0..2], "\r\n")) return error.Malformed;
            self.consume(2);
            try dst.writeAll(&.{"\r\n"}, timeout);
        }
    }

    /// Forwards until the peer closes; the destination must then close too.
    pub fn pumpUntilClose(self: *Conn, dst: *Conn, timeout: Io.Timeout) Error!void {
        while (try self.next(timeout)) |chunk| {
            try dst.writeAll(&.{chunk}, timeout);
            self.consume(chunk.len);
        }
    }

    pub fn sendSimple(self: *Conn, status: u16, reason: []const u8, body: []const u8, keep_alive: bool, timeout: Io.Timeout) void {
        var buf: [512]u8 = undefined;
        const head = std.fmt.bufPrint(&buf, "HTTP/1.1 {d} {s}\r\nContent-Type: text/plain\r\nContent-Length: {d}\r\nConnection: {s}\r\n\r\n", .{
            status, reason, body.len, if (keep_alive) "keep-alive" else "close",
        }) catch return;
        self.writeAll(&.{ head, body }, timeout) catch {};
    }

    pub fn sendRedirect(self: *Conn, status: u16, location: []const u8, keep_alive: bool, timeout: Io.Timeout) void {
        const reason: []const u8 = switch (status) {
            301 => "Moved Permanently",
            302 => "Found",
            303 => "See Other",
            307 => "Temporary Redirect",
            308 => "Permanent Redirect",
            else => return,
        };
        var buf: [max_head_bytes + 512]u8 = undefined;
        const head = std.fmt.bufPrint(&buf, "HTTP/1.1 {d} {s}\r\nLocation: {s}\r\nContent-Length: 0\r\nConnection: {s}\r\n\r\n", .{
            status, reason, location, if (keep_alive) "keep-alive" else "close",
        }) catch return;
        self.writeAll(&.{head}, timeout) catch {};
    }
};

pub fn timeoutMs(value: u32) Io.Timeout {
    return .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(value), .clock = .awake } };
}

pub fn isToken(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| {
        switch (c) {
            'a'...'z', 'A'...'Z', '0'...'9', '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~' => {},
            else => return false,
        }
    }
    return true;
}

pub fn hasToken(comma_list: []const u8, needle: []const u8) bool {
    var it = std.mem.splitScalar(u8, comma_list, ',');
    while (it.next()) |part| {
        if (std.ascii.eqlIgnoreCase(std.mem.trim(u8, part, " \t"), needle)) return true;
    }
    return false;
}

/// Return the single valid protocol only when request explicitly asks for Upgrade.
pub fn upgradeProtocol(headers: []const Header) ?[]const u8 {
    var protocol: ?[]const u8 = null;
    var connection_upgrade = false;
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, "connection") and hasToken(header.value, "upgrade")) {
            connection_upgrade = true;
        }
        if (!std.ascii.eqlIgnoreCase(header.name, "upgrade")) continue;
        if (protocol != null) return null;
        const value = std.mem.trim(u8, header.value, " \t");
        const slash = std.mem.indexOfScalar(u8, value, '/');
        const valid = if (slash) |index|
            std.mem.indexOfScalar(u8, value[index + 1 ..], '/') == null and isToken(value[0..index]) and isToken(value[index + 1 ..])
        else
            isToken(value);
        if (!valid) return null;
        protocol = value;
    }
    return if (connection_upgrade) protocol else null;
}

pub fn hopByHop(name: []const u8) bool {
    return std.ascii.eqlIgnoreCase(name, "connection") or
        std.ascii.eqlIgnoreCase(name, "keep-alive") or
        std.ascii.eqlIgnoreCase(name, "proxy-connection") or
        std.ascii.eqlIgnoreCase(name, "te") or
        std.ascii.eqlIgnoreCase(name, "trailer") or
        std.ascii.eqlIgnoreCase(name, "upgrade");
}

/// Writes a request/response head. Hop-by-hop fields and headers named by
/// `Connection` are dropped unless `keep_upgrade` forwards a 101 handshake.
/// Content-Length and Transfer-Encoding are framing, not hop-by-hop, here.
pub fn writeFilteredHead(
    dst: *Conn,
    first_line: []const u8,
    headers: []const Header,
    extra: []const u8,
    keep_upgrade: bool,
    timeout: Io.Timeout,
) Error!void {
    var bytes: [max_head_bytes + 512]u8 = undefined;
    var head = Io.Writer.fixed(&bytes);
    head.print("{s}\r\n", .{first_line}) catch return error.WriteFailed;
    const upgrade_protocol = if (keep_upgrade) upgradeProtocol(headers) orelse return error.Malformed else null;
    for (headers) |h| {
        if (keep_upgrade) {
            if (hopByHop(h.name) or connectionNames(headers, h.name)) continue;
        } else {
            if (hopByHop(h.name)) continue;
            if (connectionNames(headers, h.name)) continue;
        }
        head.print("{s}: {s}\r\n", .{ h.name, h.value }) catch return error.WriteFailed;
    }
    if (upgrade_protocol) |protocol| head.print("Connection: Upgrade\r\nUpgrade: {s}\r\n", .{protocol}) catch return error.WriteFailed;
    head.print("{s}\r\n", .{extra}) catch return error.WriteFailed;
    try dst.writeAll(&.{head.buffered()}, timeout);
}

pub fn writeRequestHead(
    dst: *Conn,
    method: []const u8,
    target: []const u8,
    headers: []const Header,
    forwarded_for: []const u8,
    forwarded_proto: []const u8,
    upgrade_protocol: ?[]const u8,
    timeout: Io.Timeout,
) Error!void {
    var bytes: [max_head_bytes + 512]u8 = undefined;
    var head = Io.Writer.fixed(&bytes);
    head.print("{s} {s} HTTP/1.1\r\n", .{ method, target }) catch return error.WriteFailed;
    for (headers) |h| {
        if (hopByHop(h.name)) continue;
        if (connectionNames(headers, h.name)) continue;
        if (std.ascii.eqlIgnoreCase(h.name, "x-forwarded-for")) continue;
        if (std.ascii.eqlIgnoreCase(h.name, "x-forwarded-proto")) continue;
        if (std.ascii.eqlIgnoreCase(h.name, "x-forwarded-host")) continue;
        head.print("{s}: {s}\r\n", .{ h.name, h.value }) catch return error.WriteFailed;
    }
    if (upgrade_protocol) |protocol| head.print("Connection: Upgrade\r\nUpgrade: {s}\r\n", .{protocol}) catch return error.WriteFailed;
    head.print("X-Forwarded-For: {s}\r\nX-Forwarded-Proto: {s}\r\n\r\n", .{ forwarded_for, forwarded_proto }) catch return error.WriteFailed;
    try dst.writeAll(&.{head.buffered()}, timeout);
}

fn connectionNames(headers: []const Header, name: []const u8) bool {
    for (headers) |h| {
        if (!std.ascii.eqlIgnoreCase(h.name, "connection")) continue;
        if (hasToken(h.value, name)) return true;
    }
    return false;
}

test "request header delimiter split across reads" {
    var io_instance: Io.Threaded = .init(std.testing.allocator, .{});
    defer io_instance.deinit();
    const io = io_instance.io();
    const address = try net.IpAddress.parse("127.0.0.1", 0);
    var server = try address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.getPort();
    const connect_address = try net.IpAddress.parse("127.0.0.1", port);
    const client_stream = try connect_address.connect(io, .{ .mode = .stream });
    defer client_stream.close(io);
    const server_stream = try server.accept(io);
    defer server_stream.close(io);

    const Writer = struct {
        fn run(io_: Io, stream: net.Stream) void {
            var buf: [128]u8 = undefined;
            var w = stream.writer(io_, &buf);
            w.interface.writeAll("GET /split HTTP/1.1\r\nHost: a\r\n\r") catch return;
            w.interface.flush() catch return;
            Io.sleep(io_, Io.Duration.fromMilliseconds(50), .awake) catch {};
            w.interface.writeAll("\n") catch return;
            w.interface.flush() catch return;
        }
    };
    const thread = try std.Thread.spawn(.{}, Writer.run, .{ io, client_stream });
    thread.join();

    var conn = Conn.init(io, server_stream);
    const req = (try conn.readRequest(.none)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings("/split", req.path);
    try std.testing.expectEqualStrings("a", req.host);
}

test "request parsing rejects conflicting framing" {
    var io_instance: Io.Threaded = .init(std.testing.allocator, .{});
    defer io_instance.deinit();
    const io = io_instance.io();
    const address = try net.IpAddress.parse("127.0.0.1", 0);
    var server = try address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.getPort();
    const connect_address = try net.IpAddress.parse("127.0.0.1", port);
    const client_stream = try connect_address.connect(io, .{ .mode = .stream });
    defer client_stream.close(io);
    const server_stream = try server.accept(io);
    defer server_stream.close(io);

    var client = Conn.init(io, client_stream);
    var origin = Conn.init(io, server_stream);
    const msg = "POST /x HTTP/1.1\r\nHost: a\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n";
    try client.writeAll(&.{msg}, .none);
    try std.testing.expectError(error.Malformed, origin.readRequest(.none));
}

test "header modifier is case-insensitive and applies set add remove" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const input = [_]Header{
        .{ .name = "X-Set", .value = "old" },
        .{ .name = "x-add", .value = "original" },
        .{ .name = "X-Remove", .value = "drop" },
    };
    const modifier = config.HeaderModifier{
        .set = &.{.{ .name = "x-set", .value = "fixed" }},
        .add = &.{.{ .name = "X-Add", .value = "extra" }},
        .remove = &.{"x-remove"},
    };
    const headers = try applyHeaderModifier(arena.allocator(), &input, modifier);
    try std.testing.expectEqual(@as(usize, 2), headers.len);
    var saw_set = false;
    var saw_add = false;
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, "x-set")) {
            saw_set = true;
            try std.testing.expectEqualStrings("fixed", header.value);
        } else if (std.ascii.eqlIgnoreCase(header.name, "x-add")) {
            saw_add = true;
            try std.testing.expectEqualStrings("original,extra", header.value);
        }
    }
    try std.testing.expect(saw_set and saw_add);
}
