//! Black-box tests: the real binary on loopback with independent origins.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const seimbang = @import("seimbang");
const http1 = seimbang.http1;

const allocator = std.heap.page_allocator;
const io = std.testing.io;
const timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromSeconds(5), .clock = .awake } };
const short_timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(300), .clock = .awake } };

fn exePath() []const u8 {
    return if (@import("builtin").os.tag == .windows) "zig-out/bin/seimbang.exe" else "zig-out/bin/seimbang";
}

fn freePort() !u16 {
    const address = try net.IpAddress.parse("127.0.0.1", 0);
    var server = try address.listen(io, .{});
    const port = server.socket.address.getPort();
    server.deinit(io);
    return port;
}

fn connectTo(address: net.IpAddress) !net.Stream {
    return seimbang.netutil.connect(allocator, io, address, 5000);
}

fn writeFile(path: []const u8, data: []const u8) !void {
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = data });
}

fn readSome(stream: net.Stream, buf: []u8, wait: Io.Timeout) ?usize {
    var iov = [1][]u8{buf};
    const result = io.operateTimeout(.{ .net_read = .{
        .socket_handle = stream.socket.handle,
        .data = &iov,
    } }, if (@import("builtin").os.tag == .windows) .none else wait) catch return null;
    const read = result.net_read catch return null;
    if (read.data_len == 0) return 0;
    return read.data_len;
}

fn readAll(stream: net.Stream, buf: []u8) ![]u8 {
    var out = std.ArrayList(u8).empty;
    errdefer out.deinit(allocator);
    while (true) {
        const n = readSome(stream, buf, timeout) orelse break;
        if (n == 0) break;
        try out.appendSlice(allocator, buf[0..n]);
    }
    return out.toOwnedSlice(allocator);
}

fn readUntil(stream: net.Stream, buf: []u8, marker: []const u8) ![]u8 {
    var out = std.ArrayList(u8).empty;
    errdefer out.deinit(allocator);
    while (std.mem.indexOf(u8, out.items, marker) == null) {
        const n = readSome(stream, buf, timeout) orelse break;
        if (n == 0) break;
        try out.appendSlice(allocator, buf[0..n]);
    }
    return out.toOwnedSlice(allocator);
}

fn request(port: u16, text: []const u8) ![]u8 {
    const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
    defer stream.close(io);
    var wbuf: [4096]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.writeAll(text);
    try writer.interface.flush();

    var rbuf: [4096]u8 = undefined;
    const result = try readAll(stream, &rbuf);

    return result;
}

const Control = struct {
    fn command(port: u16, text: []const u8) ![]u8 {
        const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
        defer stream.close(io);
        var wbuf: [256]u8 = undefined;
        var writer = stream.writer(io, &wbuf);
        try writer.interface.writeAll(text);
        try writer.interface.writeAll("\n");
        try writer.interface.flush();
        var rbuf: [2048]u8 = undefined;
        return readAll(stream, &rbuf);
    }
};

const Harness = struct {
    port: u16,
    admin_port: u16,
    control_port: u16,
    child: *std.process.Child,
    path: []u8,

    fn start(config: []const u8, port: u16, admin_port: u16, control_port: u16) !Harness {
        const stamp = Io.Timestamp.now(io, .real).nanoseconds;
        const path = try std.fmt.allocPrint(allocator, "test-proxy-{d}.json", .{@as(u64, @intCast(@mod(stamp, 1_000_000_000)))});
        errdefer allocator.free(path);
        try writeFile(path, config);
        errdefer std.Io.Dir.cwd().deleteFile(io, path) catch {};

        const child = try allocator.create(std.process.Child);
        errdefer allocator.destroy(child);
        child.* = try std.process.spawn(io, .{
            .argv = &.{ exePath(), "serve", "--config", path },
            .stdin = .ignore,
            .stdout = .ignore,
            .stderr = .ignore,
        });
        errdefer {
            child.kill(io);
            Io.sleep(io, Io.Duration.fromMilliseconds(150), .awake) catch {};
        }

        var waited: u64 = 0;
        while (waited < 5000) : (waited += 50) {
            const reply = Control.command(control_port, "status") catch {
                Io.sleep(io, Io.Duration.fromMilliseconds(50), .awake) catch {};
                continue;
            };
            defer allocator.free(reply);
            return .{ .port = port, .admin_port = admin_port, .control_port = control_port, .child = child, .path = path };
        }
        return error.ProxyNotReady;
    }

    fn stop(self: *Harness) void {
        _ = Control.command(self.control_port, "shutdown") catch {};
        self.child.kill(io);
        allocator.destroy(self.child);
        Io.sleep(io, Io.Duration.fromMilliseconds(150), .awake) catch {};
        std.Io.Dir.cwd().deleteFile(io, self.path) catch {};
        allocator.free(self.path);
        self.* = undefined;
    }
};

const Mode = enum { fixed, fixed_then_close, chunked_echo, sse, websocket, websocket_mismatch, hang, close, header_echo };

const Origin = struct {
    server: net.Server,
    accept_thread: std.Thread = undefined,
    running: std.atomic.Value(bool) = .init(true),
    mode: Mode,
    port: u16,
    label: []const u8 = "origin-a",
    connections: std.atomic.Value(u32) = .init(0),

    fn start(mode: Mode) !*Origin {
        return startLabel(mode, "origin-a");
    }

    fn startLabel(mode: Mode, label: []const u8) !*Origin {
        const address = try net.IpAddress.parse("127.0.0.1", 0);
        const server = try address.listen(io, .{ .kernel_backlog = 32, .reuse_address = @import("builtin").os.tag != .windows });
        const self = try allocator.create(Origin);
        self.* = .{ .server = server, .mode = mode, .port = server.socket.address.getPort(), .label = label };
        self.accept_thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
        return self;
    }

    /// Bind a specific port (for recovery tests).
    fn startOn(mode: Mode, port: u16) !*Origin {
        const address = try net.IpAddress.parse("127.0.0.1", port);
        const server = try address.listen(io, .{ .kernel_backlog = 32, .reuse_address = @import("builtin").os.tag != .windows });
        const self = try allocator.create(Origin);
        self.* = .{ .server = server, .mode = mode, .port = port };
        self.accept_thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
        return self;
    }

    fn stop(self: *Origin) void {
        self.running.store(false, .release);
        const wake: ?net.IpAddress = net.IpAddress.parse("127.0.0.1", self.port) catch null;
        if (wake) |address| {
            const stream: ?net.Stream = address.connect(io, .{ .mode = .stream, .timeout = .none }) catch null;
            if (stream) |s| s.close(io);
        }
        self.accept_thread.join();
        self.server.deinit(io);
    }

    fn acceptLoop(self: *Origin) void {
        while (self.running.load(.acquire)) {
            const stream = self.server.accept(io) catch break;
            if (!self.running.load(.acquire)) {
                stream.close(io);
                break;
            }
            _ = self.connections.fetchAdd(1, .monotonic);
            const thread = std.Thread.spawn(.{}, handle, .{ self, stream }) catch {
                stream.close(io);
                continue;
            };
            thread.detach();
        }
    }

    fn handle(self: *Origin, stream: net.Stream) void {
        defer stream.close(io);
        var conn = http1.Conn.init(io, stream);
        if (self.mode == .close) return;
        var body_buf: [4096]u8 = undefined;
        while (true) {
            const maybe_req = conn.readRequest(timeout) catch return;
            const req = maybe_req orelse return;
            const body = readRequestBody(&conn, req, &body_buf) catch return;
            switch (self.mode) {
                .fixed => {
                    var head: [128]u8 = undefined;
                    const h = std.fmt.bufPrint(&head, "HTTP/1.1 200 OK\r\nContent-Length: {d}\r\n\r\n{s}", .{ self.label.len, self.label }) catch return;
                    conn.writeAll(&.{h}, timeout) catch return;
                },
                .fixed_then_close => {
                    var head: [128]u8 = undefined;
                    const h = std.fmt.bufPrint(&head, "HTTP/1.1 200 OK\r\nContent-Length: {d}\r\n\r\n{s}", .{ self.label.len, self.label }) catch return;
                    conn.writeAll(&.{h}, timeout) catch return;
                    return;
                },
                .header_echo => {
                    const set = requestHeader(req.headers, "x-set") orelse "";
                    const add = requestHeader(req.headers, "x-add") orelse "";
                    const removed = requestHeader(req.headers, "x-remove");
                    var response_body: [512]u8 = undefined;
                    const text = std.fmt.bufPrint(&response_body, "set={s};add={s};removed={s}", .{ set, add, if (removed == null) "yes" else "no" }) catch return;
                    var response_head: [768]u8 = undefined;
                    const head = std.fmt.bufPrint(&response_head, "HTTP/1.1 200 OK\r\nX-Origin: original\r\nContent-Length: {d}\r\n\r\n{s}", .{ text.len, text }) catch return;
                    conn.writeAll(&.{head}, timeout) catch return;
                },
                .chunked_echo => {
                    var head: [128]u8 = undefined;
                    const h = std.fmt.bufPrint(&head, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{x}\r\n", .{body.len}) catch return;
                    conn.writeAll(&.{ h, body, "\r\n0\r\n\r\n" }, timeout) catch return;
                },
                .sse => {
                    conn.writeAll(&.{"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"}, timeout) catch return;
                    conn.writeAll(&.{"e\r\nevent: first\n\n\r\n"}, timeout) catch return;
                    Io.sleep(io, Io.Duration.fromMilliseconds(900), .awake) catch return;
                    conn.writeAll(&.{"f\r\nevent: second\n\n\r\n0\r\n\r\n"}, timeout) catch return;
                },
                .websocket, .websocket_mismatch => {
                    var connection_upgrade = false;
                    for (req.headers) |header| {
                        if (std.ascii.eqlIgnoreCase(header.name, "connection") and std.ascii.eqlIgnoreCase(std.mem.trim(u8, header.value, " \t"), "upgrade")) {
                            connection_upgrade = true;
                        }
                    }
                    const protocol = req.upgrade orelse {
                        conn.writeAll(&.{"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"}, timeout) catch return;
                        return;
                    };
                    if (!connection_upgrade) {
                        conn.writeAll(&.{"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"}, timeout) catch return;
                        return;
                    }
                    var upgrade_head: [256]u8 = undefined;
                    const response_protocol = if (self.mode == .websocket_mismatch) "wrong-protocol" else protocol;
                    const head = std.fmt.bufPrint(&upgrade_head, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade, X-Internal\r\nUpgrade: {s}\r\nX-Internal: secret\r\n\r\n", .{response_protocol}) catch return;
                    conn.writeAll(&.{head}, timeout) catch return;
                    var raw: [1024]u8 = undefined;
                    while (true) {
                        var iov = [1][]u8{&raw};
                        const n = conn.stream.read(io, &iov) catch return;
                        if (n == 0) return;
                        conn.writeAll(&.{raw[0..n]}, timeout) catch return;
                    }
                },
                .hang => {
                    Io.sleep(io, Io.Duration.fromMilliseconds(1500), .awake) catch return;
                    conn.writeAll(&.{"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nyes"}, timeout) catch return;
                },
                .close => return,
            }
            if (!req.keep_alive) return;
        }
    }

    fn readRequestBody(conn: *http1.Conn, req: http1.Request, body_buf: []u8) ![]const u8 {
        var len: usize = 0;
        if (req.chunked) {
            while (true) {
                const line = (try conn.readLine(timeout)) orelse return error.Malformed;
                const semi = std.mem.indexOfScalar(u8, line, ';') orelse line.len;
                const size = try std.fmt.parseInt(usize, std.mem.trim(u8, line[0..semi], " \t"), 16);
                if (size == 0) {
                    while (true) {
                        const trailer = (try conn.readLine(timeout)) orelse return error.Malformed;
                        if (trailer.len == 0) return body_buf[0..len];
                    }
                }
                var copied: usize = 0;
                while (copied < size) {
                    const chunk = (try conn.next(timeout)) orelse return error.Malformed;
                    const take = @min(chunk.len, size - copied);
                    if (len + take <= body_buf.len) {
                        @memcpy(body_buf[len .. len + take], chunk[0..take]);
                        len += take;
                    }
                    copied += take;
                    conn.consume(take);
                }
                const crlf = (try conn.next(timeout)) orelse return error.Malformed;
                if (crlf.len < 2) return error.Malformed;
                conn.consume(2);
            }
        }
        if (req.content_length) |n| {
            var remaining = n;
            while (remaining > 0) {
                const chunk = (try conn.next(timeout)) orelse return error.Malformed;
                const take: usize = @intCast(@min(remaining, chunk.len));
                if (len + take <= body_buf.len) {
                    @memcpy(body_buf[len .. len + take], chunk[0..take]);
                    len += take;
                }
                conn.consume(take);
                remaining -= take;
            }
        }
        return body_buf[0..len];
    }
};

fn requestHeader(headers: []const http1.Header, name: []const u8) ?[]const u8 {
    for (headers) |header| if (std.ascii.eqlIgnoreCase(header.name, name)) return header.value;
    return null;
}

fn configText(
    buf: []u8,
    port: u16,
    admin_port: u16,
    control_port: u16,
    origin_ports: []const u16,
    stream_idle_ms: u32,
    max_upstream: u32,
    workers: u32,
) ![]const u8 {
    var w = Io.Writer.fixed(buf);
    try w.print(
        \\{{"schema_version":1,"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","host":"localhost","path_prefix":"/","backends":[{{"group":"origin","weight":1}}]}}],
        \\"backend_groups":[{{"name":"origin","protocol":"http1","endpoints":[
    , .{port});
    for (origin_ports, 0..) |p, i| {
        if (i > 0) try w.writeAll(",");
        try w.print("\"127.0.0.1:{d}\"", .{p});
    }
    try w.print(
        \\]}}],"workers":{d},"limits":{{"stream_idle_timeout_ms":{d},"header_timeout_ms":3000,"connect_timeout_ms":300,"max_upstream_per_group":{d},"max_connections":64}},
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ workers, stream_idle_ms, max_upstream, admin_port, control_port });
    return w.buffered();
}

test "http1 fixed length round trip" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.fixed);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 800, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();
    const response = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(response);
    try std.testing.expect(std.mem.indexOf(u8, response, "200 OK") != null);
    try std.testing.expect(std.mem.endsWith(u8, response, "origin-a"));
}

test "http1 Gateway API request and response header modifiers" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.header_echo);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","host":"localhost","path_prefix":"/",
        \\"request_header_modifier":{{"set":[{{"name":"X-Set","value":"fixed"}}],"add":[{{"name":"X-Add","value":"extra"}}],"remove":["X-Remove"]}},
        \\"response_header_modifier":{{"set":[{{"name":"X-Origin","value":"gateway"}}]}},
        \\"backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:{d}"]}}],
        \\"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ port, origin.port, control_port });
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();
    const response = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nX-Set: old\r\nX-Add: original\r\nX-Remove: drop\r\nConnection: close\r\n\r\n");
    defer allocator.free(response);
    try std.testing.expect(std.mem.indexOf(u8, response, "X-Origin: gateway\r\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, response, "set=fixed;add=original,extra;removed=yes") != null);
}

test "unknown backend group fails check" {
    var buf: [2048]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"listeners":[{{"name":"web","address":"127.0.0.1:0"}}],
        \\"routes":[{{"listener":"web","path_prefix":"/","backends":[{{"group":"missing"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:1"]}}]}}
    , .{});
    const path = "test-invalid-group.json";
    try writeFile(path, cfg);
    defer std.Io.Dir.cwd().deleteFile(io, path) catch {};
    const result = try std.process.run(allocator, io, .{ .argv = &.{ exePath(), "check", "--config", path } });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);
    try std.testing.expect(switch (result.term) {
        .exited => |code| code != 0,
        else => true,
    });
    try std.testing.expect(std.mem.indexOf(u8, result.stderr, "unknown backend_group") != null);
}

test "non-numeric endpoint port fails check" {
    var buf: [2048]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"listeners":[{{"name":"web","address":"127.0.0.1:0"}}],
        \\"routes":[{{"listener":"web","path_prefix":"/","backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:http"]}}]}}
    , .{});
    const path = "test-invalid-port.json";
    try writeFile(path, cfg);
    defer std.Io.Dir.cwd().deleteFile(io, path) catch {};
    const result = try std.process.run(allocator, io, .{ .argv = &.{ exePath(), "check", "--config", path } });
    defer allocator.free(result.stdout);
    defer allocator.free(result.stderr);
    try std.testing.expect(switch (result.term) {
        .exited => |code| code != 0,
        else => true,
    });
    try std.testing.expect(std.mem.indexOf(u8, result.stderr, "port must be numeric") != null);
}

test "http1 chunked echo" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.chunked_echo);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 800, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const body = "hello chunked world";
    var req_buf: [256]u8 = undefined;
    const req = try std.fmt.bufPrint(&req_buf, "POST /upload HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{x}\r\n{s}\r\n0\r\n\r\n", .{ body.len, body });
    const response = try request(port, req);
    defer allocator.free(response);
    try std.testing.expect(std.mem.indexOf(u8, response, "200 OK") != null);
    try std.testing.expect(std.mem.indexOf(u8, response, body) != null);
}

test "http1 sse forwards before completion" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.sse);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 2000, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
    defer stream.close(io);
    var wbuf: [512]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.writeAll("GET /events HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    try writer.interface.flush();

    const start = Io.Timestamp.now(io, .awake);
    var first_ms: ?i64 = null;
    var seen_second = false;
    var rbuf: [4096]u8 = undefined;
    while (true) {
        var iov = [1][]u8{&rbuf};
        const n = stream.read(io, &iov) catch break;
        if (n == 0) break;
        if (first_ms == null and std.mem.indexOf(u8, rbuf[0..n], "first") != null) {
            first_ms = Io.Timestamp.durationTo(start, Io.Timestamp.now(io, .awake)).toMilliseconds();
        }
        if (std.mem.indexOf(u8, rbuf[0..n], "second") != null) {
            seen_second = true;
            break;
        }
    }
    try std.testing.expect(seen_second);
    // The origin holds the second event for 900 ms; the first one must arrive
    // while the exchange is still open.
    try std.testing.expect(first_ms != null);
    try std.testing.expect(first_ms.? < 700);
}

test "http1 websocket and custom upgrade bidirectional tunnel" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.websocket);
    defer origin.stop();
    const protocols = [_][]const u8{ "websocket", "luncur-tunnel/1" };
    for (protocols) |protocol| {
        {
            const port = try freePort();
            const control_port = try freePort();
            const admin_port = try freePort();
            var buf: [4096]u8 = undefined;
            const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 2000, 8, 1);
            var harness = try Harness.start(cfg, port, admin_port, control_port);
            defer harness.stop();

            const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
            defer stream.close(io);
            var wbuf: [512]u8 = undefined;
            var writer = stream.writer(io, &wbuf);
            try writer.interface.print("GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: {s}\r\n\r\n", .{protocol});
            try writer.interface.flush();

            var rbuf: [1024]u8 = undefined;
            var head_bytes = std.ArrayList(u8).empty;
            defer head_bytes.deinit(allocator);
            while (std.mem.indexOf(u8, head_bytes.items, "\r\n\r\n") == null) {
                var iov = [1][]u8{&rbuf};
                const n = stream.read(io, &iov) catch 0;
                if (n == 0) break;
                try head_bytes.appendSlice(allocator, rbuf[0..n]);
            }
            try std.testing.expect(std.mem.indexOf(u8, head_bytes.items, "101") != null);
            try std.testing.expect(std.mem.indexOf(u8, head_bytes.items, protocol) != null);
            try std.testing.expect(std.mem.indexOf(u8, head_bytes.items, "X-Internal") == null);
            const greeting = "ping";
            try writer.interface.writeAll(greeting);
            try writer.interface.flush();
            var echo_bytes = std.ArrayList(u8).empty;
            defer echo_bytes.deinit(allocator);
            while (std.mem.indexOf(u8, echo_bytes.items, greeting) == null) {
                var echo_iov = [1][]u8{&rbuf};
                const n = stream.read(io, &echo_iov) catch 0;
                if (n == 0) break;
                try echo_bytes.appendSlice(allocator, rbuf[0..n]);
            }
            try std.testing.expect(std.mem.indexOf(u8, echo_bytes.items, greeting) != null);
        }
    }
}

test "http1 rejects mismatched upstream upgrade protocol" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.websocket_mismatch);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 2000, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
    defer stream.close(io);
    var wbuf: [512]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.writeAll("GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n");
    try writer.interface.flush();

    var rbuf: [1024]u8 = undefined;
    var head_bytes = std.ArrayList(u8).empty;
    defer head_bytes.deinit(allocator);
    while (std.mem.indexOf(u8, head_bytes.items, "\r\n\r\n") == null) {
        var iov = [1][]u8{&rbuf};
        const n = stream.read(io, &iov) catch 0;
        if (n == 0) break;
        try head_bytes.appendSlice(allocator, rbuf[0..n]);
    }
    try std.testing.expect(std.mem.indexOf(u8, head_bytes.items, "502 Bad Gateway") != null);
}

test "http1 pool reuse" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.fixed);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 800, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
    defer stream.close(io);
    var wbuf: [1024]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.writeAll("GET /a HTTP/1.1\r\nHost: localhost\r\n\r\nGET /b HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    try writer.interface.flush();
    var rbuf: [4096]u8 = undefined;
    const response = try readAll(stream, &rbuf);
    defer allocator.free(response);
    var count: usize = 0;
    var index: usize = 0;
    while (std.mem.indexOfPos(u8, response, index, "origin-a")) |at| {
        count += 1;
        index = at + 8;
    }
    try std.testing.expectEqual(@as(usize, 2), count);
    try std.testing.expectEqual(@as(u32, 1), origin.connections.load(.monotonic));
}

test "stale pooled upstream connection retries without marking the endpoint failed" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.fixed_then_close);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 3000, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const first = try request(port, "GET /a HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(first);
    try std.testing.expect(std.mem.indexOf(u8, first, "200 OK") != null);
    // The origin closed its keep-alive socket after responding; let the close land before reuse.
    Io.sleep(io, Io.Duration.fromMilliseconds(100), .awake) catch {};

    const second = try request(port, "GET /b HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(second);
    try std.testing.expect(std.mem.indexOf(u8, second, "200 OK") != null);
    try std.testing.expect(std.mem.endsWith(u8, second, "origin-a"));

    const third = try request(port, "GET /c HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(third);
    try std.testing.expect(std.mem.indexOf(u8, third, "200 OK") != null);
}

test "active health probe gates an unavailable endpoint" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const dead_port = try freePort();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"schema_version":1,"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","host":"localhost","path_prefix":"/","backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:{d}"],"health":{{"path":"/","interval_ms":100}}}}],
        \\"limits":{{"connect_timeout_ms":100,"header_timeout_ms":2000,"stream_idle_timeout_ms":1000,"max_connections":32}},
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ port, dead_port, admin_port, control_port });
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const gated = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(gated);
    try std.testing.expect(std.mem.indexOf(u8, gated, "503 Service Unavailable") != null);

    const origin = try Origin.startOn(.fixed, dead_port);
    defer origin.stop();
    Io.sleep(io, Io.Duration.fromMilliseconds(500), .awake) catch {};

    const healthy = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(healthy);
    try std.testing.expect(std.mem.indexOf(u8, healthy, "200 OK") != null);
}

test "reload adding a backend group serves the new group" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const first = try Origin.startLabel(.fixed, "origin-a");
    defer first.stop();
    const second = try Origin.startLabel(.fixed, "origin-b");
    defer second.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();

    var buf: [4096]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"schema_version":1,"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","host":"localhost","path_prefix":"/","backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:{d}"]}}],
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ port, first.port, admin_port, control_port });
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const before = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(before);
    try std.testing.expect(std.mem.indexOf(u8, before, "origin-a") != null);

    var buf2: [4096]u8 = undefined;
    const cfg2 = try std.fmt.bufPrint(&buf2,
        \\{{"schema_version":1,"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","host":"localhost","path_prefix":"/","backends":[{{"group":"canary"}}]}}],
        \\"backend_groups":[
        \\  {{"name":"origin","endpoints":["127.0.0.1:{d}"]}},
        \\  {{"name":"canary","endpoints":["127.0.0.1:{d}"]}}],
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ port, first.port, second.port, admin_port, control_port });
    try writeFile(harness.path, cfg2);
    const reload = try Control.command(control_port, "reload");
    defer allocator.free(reload);
    try std.testing.expect(std.mem.indexOf(u8, reload, "\"ok\":true") != null);

    const after = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(after);
    try std.testing.expect(std.mem.indexOf(u8, after, "origin-b") != null);
}

test "upstream timeout returns 504" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.hang);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 300, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();
    const response = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(response);
    try std.testing.expect(std.mem.indexOf(u8, response, "504 Gateway Timeout") != null);
}

test "keep-alive idle timeout is separate from header timeout" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.fixed);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"schema_version":1,"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","path_prefix":"/","backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:{d}"]}}],
        \\"limits":{{"header_timeout_ms":200,"idle_timeout_ms":1500}},
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ port, origin.port, admin_port, control_port });
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
    defer stream.close(io);
    var wbuf: [1024]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.writeAll("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    try writer.interface.flush();
    var rbuf: [4096]u8 = undefined;
    const first = try readUntil(stream, &rbuf, "\r\n\r\norigin-a");
    defer allocator.free(first);
    try std.testing.expect(std.mem.indexOf(u8, first, "200 OK") != null);

    Io.sleep(io, Io.Duration.fromMilliseconds(500), .awake) catch {};
    try writer.interface.writeAll("GET /again HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    try writer.interface.flush();
    const second = try readUntil(stream, &rbuf, "\r\n\r\norigin-a");
    defer allocator.free(second);
    try std.testing.expect(std.mem.indexOf(u8, second, "200 OK") != null);
}

test "health transition recovers without restarting" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const dead_port = try freePort();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{dead_port}, 800, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const failed = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(failed);
    try std.testing.expect(std.mem.indexOf(u8, failed, "502 Bad Gateway") != null);

    const origin = try Origin.startOn(.fixed, dead_port);
    defer origin.stop();
    try std.testing.expect(harness.control_port != 0);
    Io.sleep(io, Io.Duration.fromMilliseconds(seimbang.health.passive_cooldown_ns / std.time.ns_per_ms + 100), .awake) catch {};

    const recovered = try request(port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(recovered);
    try std.testing.expect(std.mem.indexOf(u8, recovered, "200 OK") != null);
}

test "http1 pool saturation stays bounded across workers" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const slow_origin = try Origin.start(.hang);
    defer slow_origin.stop();
    const fast_origin = try Origin.start(.fixed);
    defer fast_origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"schema_version":1,"workers":4,"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","path_prefix":"/slow","backends":[{{"group":"slow"}}]}},{{"listener":"web","path_prefix":"/fast","backends":[{{"group":"fast"}}]}}],
        \\"backend_groups":[{{"name":"slow","endpoints":["127.0.0.1:{d}"]}},{{"name":"fast","endpoints":["127.0.0.1:{d}"]}}],
        \\"limits":{{"stream_idle_timeout_ms":400,"header_timeout_ms":3000,"connect_timeout_ms":300,"max_upstream_per_group":1,"max_connections":64}},
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ port, slow_origin.port, fast_origin.port, admin_port, control_port });
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    // Occupy the only upstream slot with a slow request.
    var slow = io.async(struct {
        fn run(p: u16) void {
            const reply = request(p, "GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n") catch return;
            allocator.free(reply);
        }
    }.run, .{port});
    defer slow.await(io);
    Io.sleep(io, Io.Duration.fromMilliseconds(100), .awake) catch {};

    const saturated = try request(port, "GET /slow/other HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(saturated);
    try std.testing.expect(std.mem.indexOf(u8, saturated, "503 Service Unavailable") != null);

    const isolated = try request(port, "GET /fast HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(isolated);
    try std.testing.expect(std.mem.indexOf(u8, isolated, "200 OK") != null);
    try std.testing.expect(std.mem.endsWith(u8, isolated, "origin-a"));
}

test "connection ceiling refuses overflow and recovers capacity" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const slow_origin = try Origin.start(.hang);
    defer slow_origin.stop();
    const fast_origin = try Origin.start(.fixed);
    defer fast_origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try std.fmt.bufPrint(&buf,
        \\{{"schema_version":1,"workers":4,"listeners":[{{"name":"web","address":"127.0.0.1:{d}"}}],
        \\"routes":[{{"listener":"web","path_prefix":"/slow","backends":[{{"group":"slow"}}]}},{{"listener":"web","path_prefix":"/fast","backends":[{{"group":"fast"}}]}}],
        \\"backend_groups":[{{"name":"slow","endpoints":["127.0.0.1:{d}"]}},{{"name":"fast","endpoints":["127.0.0.1:{d}"]}}],
        \\"limits":{{"stream_idle_timeout_ms":400,"header_timeout_ms":2000,"connect_timeout_ms":300,"max_connections":1}},
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"127.0.0.1:{d}"}}}}
    , .{ port, slow_origin.port, fast_origin.port, admin_port, control_port });
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const slow = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
    defer slow.close(io);
    var wbuf: [256]u8 = undefined;
    var writer = slow.writer(io, &wbuf);
    try writer.interface.writeAll("GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    try writer.interface.flush();
    Io.sleep(io, Io.Duration.fromMilliseconds(100), .awake) catch {};

    const overflow = try request(port, "GET /fast HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(overflow);
    try std.testing.expect(std.mem.indexOf(u8, overflow, "503 Service Unavailable") != null);
    try std.testing.expect(std.mem.indexOf(u8, overflow, "connection limit reached") != null);

    Io.sleep(io, Io.Duration.fromMilliseconds(700), .awake) catch {};
    const recovered = try request(port, "GET /fast HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(recovered);
    try std.testing.expect(std.mem.indexOf(u8, recovered, "200 OK") != null);
    try std.testing.expect(std.mem.endsWith(u8, recovered, "origin-a"));

    const status = try request(admin_port, "GET /api/v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(status);
    try std.testing.expect(std.mem.indexOf(u8, status, "\"active\":0") != null);
    try std.testing.expect(std.mem.indexOf(u8, status, "\"refused\":1") != null);
}

test "reload advances generation and keeps the client connection" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const first = try Origin.startLabel(.fixed, "origin-a");
    defer first.stop();
    const second = try Origin.startLabel(.fixed, "origin-b");
    defer second.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{first.port}, 3000, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const stream = try connectTo(try net.IpAddress.parse("127.0.0.1", port));
    defer stream.close(io);
    var wbuf: [1024]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.writeAll("GET /a HTTP/1.1\r\nHost: localhost\r\n\r\n");
    try writer.interface.flush();
    var rbuf: [4096]u8 = undefined;
    const first_response = try readUntil(stream, &rbuf, "origin-a");
    defer allocator.free(first_response);
    try std.testing.expect(std.mem.indexOf(u8, first_response, "origin-a") != null);

    var cfg2: [4096]u8 = undefined;
    const next_cfg = try configText(&cfg2, port, admin_port, control_port, &.{second.port}, 3000, 8, 1);
    try writeFile(harness.path, next_cfg);
    const reload = try Control.command(control_port, "reload");
    defer allocator.free(reload);
    try std.testing.expect(std.mem.indexOf(u8, reload, "\"ok\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, reload, "\"generation\":2") != null);

    try writer.interface.writeAll("GET /b HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    try writer.interface.flush();
    const second_response = try readAll(stream, &rbuf);
    defer allocator.free(second_response);
    try std.testing.expect(std.mem.indexOf(u8, second_response, "origin-b") != null);
}

test "public listener excludes admin endpoints and metrics stay bounded" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const origin = try Origin.start(.fixed);
    defer origin.stop();
    const port = try freePort();
    const control_port = try freePort();
    const admin_port = try freePort();
    var buf: [4096]u8 = undefined;
    const cfg = try configText(&buf, port, admin_port, control_port, &.{origin.port}, 800, 8, 1);
    var harness = try Harness.start(cfg, port, admin_port, control_port);
    defer harness.stop();

    const not_admin = try request(port, "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(not_admin);
    // Admin endpoints exist only on the admin listener; a public /metrics is
    // ordinary application traffic.
    try std.testing.expect(std.mem.indexOf(u8, not_admin, "seimbang_requests_total") == null);
    try std.testing.expect(std.mem.indexOf(u8, not_admin, "origin-a") != null);

    const live = try request(admin_port, "GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(live);
    try std.testing.expect(std.mem.indexOf(u8, live, "200 OK") != null);

    const dashboard = try request(admin_port, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(dashboard);
    try std.testing.expect(std.mem.indexOf(u8, dashboard, "text/html; charset=utf-8") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard, "name=\"viewport\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard, "href=\"/dashboard.css\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard, "id=\"health-detail\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard, "Traffic desk") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard, "id=\"accepted\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard, "id=\"refused\"") != null);

    const dashboard_script = try request(admin_port, "GET /dashboard.js HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(dashboard_script);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_script, "text/javascript") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_script, "status.ready ? \"Ready\" : \"Not ready\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_script, "endpoint.eligible ? \"Eligible\" : \"Unhealthy\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_script, "status.connections.accepted") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_script, "status.connections.refused") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_script, "$(\"rejection\").textContent = \"\";") != null);

    const dashboard_css = try request(admin_port, "GET /dashboard.css HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(dashboard_css);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_css, "text/css") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_css, "prefers-reduced-motion") != null);
    try std.testing.expect(std.mem.indexOf(u8, dashboard_css, ":focus-visible") != null);

    var i: u32 = 0;
    while (i < 20) : (i += 1) {
        var path_buf: [64]u8 = undefined;
        const path = try std.fmt.bufPrint(&path_buf, "/distinct/{d}", .{i});
        var req_buf: [256]u8 = undefined;
        const req = try std.fmt.bufPrint(&req_buf, "GET {s} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", .{path});
        const reply = try request(port, req);
        allocator.free(reply);
    }
    const metrics = try request(admin_port, "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(metrics);
    try std.testing.expect(std.mem.indexOf(u8, metrics, "seimbang_requests_total") != null);
    try std.testing.expect(std.mem.indexOf(u8, metrics, "# HELP seimbang_connections_refused_total") != null);
    try std.testing.expect(std.mem.indexOf(u8, metrics, "# TYPE seimbang_connections_refused_total counter") != null);
    try std.testing.expect(std.mem.indexOf(u8, metrics, "/distinct/0") == null);

    const status = try request(admin_port, "GET /api/v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(status);
    try std.testing.expect(std.mem.indexOf(u8, status, "\"generation\":1") != null);
    try std.testing.expect(std.mem.indexOf(u8, status, "\"endpoints\"") != null);

    const secret = "never-show-this-config-body-7f09b3";
    const invalid_config = try std.fmt.allocPrint(allocator, "{{\"schema_version\":1,\"secret\":\"{s}\"}}", .{secret});
    defer allocator.free(invalid_config);
    try writeFile(harness.path, invalid_config);
    const reload = try Control.command(control_port, "reload");
    defer allocator.free(reload);
    try std.testing.expect(std.mem.indexOf(u8, reload, "\"ok\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, reload, secret) == null);

    const rejected = try request(admin_port, "GET /api/v1/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    defer allocator.free(rejected);
    try std.testing.expect(std.mem.indexOf(u8, rejected, "\"rejected\":{\"generation\":2") != null);
    try std.testing.expect(std.mem.indexOf(u8, rejected, secret) == null);
}
