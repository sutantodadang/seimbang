//! Drives an HTTP/2 session over TCP or TLS and exposes bounded streams.
const std = @import("std");
const Io = std.Io;
const codec = @import("httpx").http2;
const http1 = @import("http1.zig");

pub const Header = codec.hpack.HeaderField;
pub const ErrorCode = codec.stream.ErrorCode;
const max_streams = 32;
const max_inbound_data = 65535;
const max_pending_headers = 8;

pub const Dispatch = struct {
    context: *anyopaque,
    run: *const fn (*anyopaque, *Stream) anyerror!void,
};

pub const Link = struct {
    allocator: std.mem.Allocator,
    conn: *http1.Conn,
    idle_ms: u32,
    dispatch: ?Dispatch,
    session: codec.connection.Session,
    mutex: Io.Mutex = .init,
    changed: Io.Condition = .init,
    children: Io.Group = .init,
    streams: std.AutoHashMapUnmanaged(u31, *Stream) = .empty,
    closed: bool = false,
    draining: bool = false,
    goaway_received: bool = false,

    pub fn init(self: *Link, allocator: std.mem.Allocator, conn: *http1.Conn, idle_ms: u32, dispatch: ?Dispatch) !void {
        self.* = .{
            .allocator = allocator,
            .conn = conn,
            .idle_ms = idle_ms,
            .dispatch = dispatch,
            .session = try codec.connection.Session.init(allocator, if (dispatch == null) .client else .server, .{
                .ctx = self,
                .onHeaders = onHeaders,
                .onData = onData,
                .onStreamEnd = onEnd,
                .onReset = onReset,
                .onGoaway = onGoaway,
            }),
        };
        self.session.manualStreamCredit = true;
        self.session.localSettings.maxConcurrentStreams = max_streams;
        self.session.localSettings.maxHeaderListSize = 16 * 1024;
        self.session.maxHeaderBlock = 24 * 1024;
    }

    pub fn deinit(self: *Link) void {
        self.children.cancel(self.conn.io);
        std.debug.assert(self.streams.count() == 0);
        self.streams.deinit(self.allocator);
        self.session.deinit();
    }

    pub fn start(self: *Link) !void {
        const io = self.conn.io;
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        try self.session.startHandshake();
        try self.flush();
    }

    pub fn readLoop(self: *Link) void {
        const io = self.conn.io;
        defer {
            self.mutex.lockUncancelable(io);
            self.closed = true;
            self.changed.broadcast(io);
            self.mutex.unlock(io);
            self.conn.stream.shutdown(io, .both) catch {};
        }
        while (true) {
            const available = self.conn.next(http1.timeoutMs(self.idle_ms)) catch return;
            const bytes = available orelse return;
            tryRead: {
                self.mutex.lock(io) catch return;
                defer self.mutex.unlock(io);
                const result = self.session.feed(bytes);
                self.conn.consume(bytes.len);
                self.changed.broadcast(io);
                self.flush() catch return;
                result catch break :tryRead;
                continue;
            }
            return;
        }
    }

    pub fn startDrain(self: *Link) !void {
        const io = self.conn.io;
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        if (self.closed or self.draining) return;
        self.draining = true;
        try self.session.beginGracefulShutdown();
        try self.session.finishGracefulShutdown();
        try self.flush();
    }

    pub const Use = enum { ready, full, retired };

    /// Capacity check for a shared client session before opening another stream.
    pub fn useState(self: *Link, stream_limit: usize) Use {
        const io = self.conn.io;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.closed or self.draining or self.goaway_received) return .retired;
        if (self.streams.count() >= @min(max_streams, stream_limit)) return .full;
        if (self.session.activeLocalStreams >= self.session.peerSettings.maxConcurrentStreams) return .full;
        return .ready;
    }

    pub fn closeSocket(self: *Link) void {
        self.conn.stream.shutdown(self.conn.io, .both) catch {};
    }

    pub fn newStream(self: *Link) !*Stream {
        const io = self.conn.io;
        try self.mutex.lock(io);
        defer self.mutex.unlock(io);
        const id = try self.session.nextClientStreamId();
        return self.createStream(id);
    }

    fn createStream(self: *Link, id: u31) !*Stream {
        if (self.streams.count() >= max_streams) return error.StreamLimit;
        const stream = try self.allocator.create(Stream);
        errdefer self.allocator.destroy(stream);
        stream.* = .{ .link = self, .id = id, .arena = .init(self.allocator), .opened_ns = Io.Timestamp.now(self.conn.io, .awake).nanoseconds };
        try self.streams.put(self.allocator, id, stream);
        return stream;
    }

    fn flush(self: *Link) !void {
        self.conn.writeAll(&.{self.session.outbound.items}, http1.timeoutMs(self.idle_ms)) catch |err| {
            self.closed = true;
            self.changed.broadcast(self.conn.io);
            self.conn.stream.shutdown(self.conn.io, .both) catch {};
            return err;
        };
        self.session.outbound.clearRetainingCapacity();
    }

    fn fromContext(ctx: ?*anyopaque) *Link {
        return @ptrCast(@alignCast(ctx.?));
    }

    fn onHeaders(ctx: ?*anyopaque, id: u31, headers: []Header, end: bool) !void {
        const self = fromContext(ctx);
        if (self.streams.get(id)) |stream| {
            try stream.enqueueHeaders(headers, end);
            return;
        }
        const dispatch = self.dispatch orelse return error.UnexpectedStream;
        if (self.draining) return error.StreamDraining;
        const stream = try self.createStream(id);
        errdefer stream.destroyLocked();
        try stream.enqueueHeaders(headers, end);
        try self.children.concurrent(self.conn.io, serveStream, .{ dispatch, stream });
    }

    fn serveStream(dispatch: Dispatch, stream: *Stream) void {
        defer stream.deinit();
        dispatch.run(dispatch.context, stream) catch stream.reset(.internalError);
    }

    fn onData(ctx: ?*anyopaque, id: u31, bytes: []const u8) !void {
        const self = fromContext(ctx);
        const stream = self.streams.get(id) orelse return error.UnknownStream;
        if (bytes.len > max_inbound_data - stream.inbound.items.len) return error.StreamBufferLimit;
        try stream.inbound.appendSlice(self.allocator, bytes);
    }

    fn onEnd(ctx: ?*anyopaque, id: u31) !void {
        if (fromContext(ctx).streams.get(id)) |stream| stream.recv_ended = true;
    }

    fn onReset(ctx: ?*anyopaque, id: u31, _: u32) void {
        if (fromContext(ctx).streams.get(id)) |stream| stream.reset_received = true;
    }

    fn onGoaway(ctx: ?*anyopaque, _: u31, _: u32, _: []const u8) void {
        fromContext(ctx).goaway_received = true;
    }
};

pub const HeaderBlock = struct { fields: []const Header, end: bool };

pub const Stream = struct {
    link: *Link,
    id: u31,
    opened_ns: i96,
    arena: std.heap.ArenaAllocator,
    header_blocks: [max_pending_headers]HeaderBlock = undefined,
    header_count: usize = 0,
    header_index: usize = 0,
    inbound: std.ArrayList(u8) = .empty,
    recv_ended: bool = false,
    send_ended: bool = false,
    sent_headers: bool = false,
    reset_received: bool = false,

    pub fn deinit(self: *Stream) void {
        const link = self.link;
        const io = link.conn.io;
        link.mutex.lockUncancelable(io);
        defer link.mutex.unlock(io);
        if (!link.closed and !self.reset_received and (!self.send_ended or !self.recv_ended)) self.resetLocked(.cancel);
        self.destroyLocked();
    }

    fn destroyLocked(self: *Stream) void {
        const link = self.link;
        _ = link.streams.remove(self.id);
        self.inbound.deinit(link.allocator);
        self.arena.deinit();
        link.allocator.destroy(self);
    }

    fn enqueueHeaders(self: *Stream, fields: []const Header, end: bool) !void {
        if (self.header_count == self.header_blocks.len) return error.HeaderBlockLimit;
        const a = self.arena.allocator();
        const copy = try a.alloc(Header, fields.len);
        for (copy, fields) |*out, in| out.* = .{ .name = try a.dupe(u8, in.name), .value = try a.dupe(u8, in.value) };
        self.header_blocks[self.header_count] = .{ .fields = copy, .end = end };
        self.header_count += 1;
        if (end) self.recv_ended = true;
    }

    pub fn receiveHeaders(self: *Stream, timeout: Io.Timeout) !?HeaderBlock {
        const link = self.link;
        const io = link.conn.io;
        const deadline = timeout.toDeadline(io);
        try link.mutex.lock(io);
        defer link.mutex.unlock(io);
        if (self.reset_received) return error.StreamReset;
        while (self.header_index == self.header_count) {
            if (self.reset_received) return error.StreamReset;
            if (self.recv_ended) return null;
            if (link.closed) return error.ConnectionClosed;
            try link.changed.waitTimeout(io, &link.mutex, deadline);
        }
        defer self.header_index += 1;
        return self.header_blocks[self.header_index];
    }

    pub fn receiveData(self: *Stream, bytes: []u8, timeout: Io.Timeout) !?[]const u8 {
        const link = self.link;
        const io = link.conn.io;
        const deadline = timeout.toDeadline(io);
        try link.mutex.lock(io);
        defer link.mutex.unlock(io);
        if (self.reset_received) return error.StreamReset;
        while (self.inbound.items.len == 0) {
            if (self.reset_received) return error.StreamReset;
            if (self.recv_ended) return null;
            if (link.closed) return error.ConnectionClosed;
            try link.changed.waitTimeout(io, &link.mutex, deadline);
        }
        const len = @min(bytes.len, self.inbound.items.len);
        @memcpy(bytes[0..len], self.inbound.items[0..len]);
        self.inbound.replaceRangeAssumeCapacity(0, len, &.{});
        return bytes[0..len];
    }

    /// Called after forwarding data so each stream replenishes only its own window.
    pub fn consumed(self: *Stream, len: usize) !void {
        const link = self.link;
        const io = link.conn.io;
        try link.mutex.lock(io);
        defer link.mutex.unlock(io);
        if (self.recv_ended or self.reset_received or link.closed) return;
        try link.session.sendWindowUpdate(self.id, @intCast(len));
        try link.flush();
    }

    pub fn sendHeaders(self: *Stream, fields: []const Header, end: bool) !void {
        const link = self.link;
        const io = link.conn.io;
        try link.mutex.lock(io);
        defer link.mutex.unlock(io);
        try self.checkOpen();
        try link.session.sendHeaders(self.id, fields, end);
        self.sent_headers = true;
        self.send_ended = end;
        try link.flush();
    }

    pub fn hasSentHeaders(self: *Stream) bool {
        const link = self.link;
        const io = link.conn.io;
        link.mutex.lockUncancelable(io);
        defer link.mutex.unlock(io);
        return self.sent_headers;
    }

    pub fn waitForCancel(self: *Stream) Io.Cancelable!void {
        const link = self.link;
        const io = link.conn.io;
        try link.mutex.lock(io);
        defer link.mutex.unlock(io);
        while (!self.reset_received and !link.closed) try link.changed.wait(io, &link.mutex);
    }

    pub fn isCanceled(self: *Stream) bool {
        const link = self.link;
        const io = link.conn.io;
        link.mutex.lockUncancelable(io);
        defer link.mutex.unlock(io);
        return self.reset_received or link.closed;
    }

    pub fn sendData(self: *Stream, data: []const u8, end: bool, timeout: Io.Timeout) !void {
        const link = self.link;
        const io = link.conn.io;
        var deadline = timeout.toDeadline(io);
        try link.mutex.lock(io);
        defer link.mutex.unlock(io);
        var rest = data;
        while (true) {
            try self.checkOpen();
            const sent = try link.session.sendData(self.id, rest, end);
            try link.flush();
            rest = rest[sent..];
            if (rest.len == 0) {
                self.send_ended = end;
                return;
            }
            if (sent == 0) {
                try link.changed.waitTimeout(io, &link.mutex, deadline);
            } else {
                deadline = timeout.toDeadline(io);
            }
        }
    }

    fn checkOpen(self: *const Stream) !void {
        if (self.reset_received) return error.StreamReset;
        if (self.send_ended or self.link.closed) return error.StreamClosed;
    }

    pub fn reset(self: *Stream, code: ErrorCode) void {
        const link = self.link;
        const io = link.conn.io;
        link.mutex.lockUncancelable(io);
        defer link.mutex.unlock(io);
        self.resetLocked(code);
    }

    fn resetLocked(self: *Stream, code: ErrorCode) void {
        if (self.reset_received or self.link.closed or (self.send_ended and self.recv_ended)) return;
        self.reset_received = true;
        self.link.changed.broadcast(self.link.conn.io);
        if (self.link.dispatch == null and !self.sent_headers) return;
        self.link.session.sendRstStream(self.id, code) catch return;
        self.link.flush() catch {};
    }
};
