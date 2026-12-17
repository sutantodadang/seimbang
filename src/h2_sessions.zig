//! Bounded shared HTTP/2 origin sessions keyed by endpoint, protocol, and policy.
const std = @import("std");
const Io = std.Io;
const config = @import("config.zig");
const http2 = @import("http2.zig");
const tls = @import("tls.zig");
const upstream = @import("upstream.zig");

pub const Lease = struct {
    pool: *Pool,
    session: *Session,
    stream: *http2.Stream,

    pub fn release(self: *Lease) void {
        self.stream.deinit();
        self.pool.releaseStream(self.session);
    }
};

pub const AcquireResult = union(enum) {
    lease: Lease,
    capacity,
};

const Session = struct {
    owner: *Pool,
    key: upstream.Key,
    origin: *upstream.Connection,
    link: http2.Link = undefined,
    active: usize = 0,
    refs: usize = 0,
    in_pool: bool = false,
    retired: bool = false,
    closed: bool = false,
};

pub const Pool = struct {
    allocator: std.mem.Allocator,
    io: Io,
    upstream: *upstream.Pools,
    mutex: Io.Mutex = .init,
    dial_mutex: Io.Mutex = .init,
    drained: Io.Condition = .init,
    sessions: std.AutoHashMapUnmanaged(upstream.Key, std.ArrayListUnmanaged(*Session)) = .empty,
    tasks: Io.Group = .init,
    live_sessions: usize = 0,
    shutting_down: bool = false,

    pub fn init(allocator: std.mem.Allocator, io: Io, upstream_pools: *upstream.Pools) !Pool {
        return .{ .allocator = allocator, .io = io, .upstream = upstream_pools };
    }

    pub fn deinit(self: *Pool) void {
        self.mutex.lockUncancelable(self.io);
        self.shutting_down = true;
        var it = self.sessions.valueIterator();
        while (it.next()) |bucket| {
            for (bucket.items) |session| {
                if (session.in_pool) {
                    session.in_pool = false;
                    session.retired = true;
                    std.debug.assert(session.refs > 0);
                    session.refs -= 1;
                }
                if (!session.closed) session.link.closeSocket();
            }
            bucket.deinit(self.allocator);
        }
        self.sessions.deinit(self.allocator);
        self.mutex.unlock(self.io);
        self.tasks.cancel(self.io);
        self.tasks.await(self.io) catch {};
        self.mutex.lockUncancelable(self.io);
        while (self.live_sessions != 0) {
            self.drained.wait(self.io, &self.mutex) catch break;
        }
        self.mutex.unlock(self.io);
    }

    fn removeFromBucketLocked(self: *Pool, session: *Session) void {
        const bucket = self.sessions.getPtr(session.key) orelse return;
        for (bucket.items, 0..) |item, index| {
            if (item == session) {
                _ = bucket.swapRemove(index);
                break;
            }
        }
        if (bucket.items.len == 0) {
            if (self.sessions.fetchRemove(session.key)) |removed| {
                var list = removed.value;
                list.deinit(self.allocator);
            }
        }
    }

    fn retireSessionLocked(self: *Pool, session: *Session) void {
        if (!session.in_pool) return;
        self.removeFromBucketLocked(session);
        session.in_pool = false;
        session.retired = true;
        std.debug.assert(session.refs > 0);
        session.refs -= 1;
        if (session.active == 0 and !session.closed) session.link.closeSocket();
    }

    /// Non-blocking attempt to open one stream on a healthy shared session.
    pub fn tryAcquire(self: *Pool, key: upstream.Key) !?Lease {
        self.mutex.lockUncancelable(self.io);
        if (self.shutting_down) {
            self.mutex.unlock(self.io);
            return error.Canceled;
        }
        if (self.sessions.getPtr(key)) |bucket| {
            var index: usize = 0;
            while (index < bucket.items.len) {
                const session = bucket.items[index];
                switch (session.link.useState(32)) {
                    .ready => {
                        const stream = session.link.newStream() catch |err| switch (err) {
                            error.StreamLimit, error.MaxConcurrentStreams => {
                                index += 1;
                                continue;
                            },
                            else => {
                                self.mutex.unlock(self.io);
                                return err;
                            },
                        };
                        session.active += 1;
                        session.refs += 1;
                        self.mutex.unlock(self.io);
                        return .{ .pool = self, .session = session, .stream = stream };
                    },
                    .full => index += 1,
                    .retired => {
                        self.retireSessionLocked(session);
                        if (self.sessions.getPtr(key) == null) break;
                        continue;
                    },
                }
            }
        }
        self.mutex.unlock(self.io);
        return null;
    }

    fn dialOrigin(
        self: *Pool,
        endpoint: config.Endpoint,
        timeout_ms: u32,
        policy: ?tls.UpstreamPolicy,
        cancel_client: ?*http2.Stream,
    ) !*upstream.Connection {
        const Result = union(enum) { connected: anyerror!*upstream.Connection, disconnected: Io.Cancelable!void };
        var results: [2]Result = undefined;
        var select = Io.Select(Result).init(self.io, &results);
        defer while (select.cancel()) |result| switch (result) {
            .connected => |opened| if (opened) |conn| {
                conn.conn.close();
                self.allocator.destroy(conn);
            } else |_| {},
            .disconnected => {},
        };
        if (cancel_client) |client| try select.concurrent(.disconnected, http2.Stream.waitForCancel, .{client});
        try select.concurrent(.connected, upstream.dial, .{ self.allocator, self.io, endpoint, timeout_ms, policy, true });
        return switch (try select.await()) {
            .connected => |result| result,
            .disconnected => error.Canceled,
        };
    }

    fn addSession(self: *Pool, key: upstream.Key, origin: *upstream.Connection, idle_ms: u32) !*Session {
        const session = try self.allocator.create(Session);
        errdefer self.allocator.destroy(session);
        errdefer self.upstream.release(key, origin, false);
        var link_initialized = false;
        errdefer if (link_initialized) session.link.deinit();
        session.* = .{
            .owner = self,
            .key = key,
            .origin = origin,
        };
        try session.link.init(self.allocator, &session.origin.conn, idle_ms, null);
        link_initialized = true;
        try session.link.start();

        self.mutex.lockUncancelable(self.io);
        if (self.shutting_down) {
            self.mutex.unlock(self.io);
            return error.Canceled;
        }
        const gop = self.sessions.getOrPut(self.allocator, key) catch |err| {
            self.mutex.unlock(self.io);
            return err;
        };
        if (!gop.found_existing) gop.value_ptr.* = .empty;
        gop.value_ptr.append(self.allocator, session) catch |err| {
            if (gop.value_ptr.items.len == 0) _ = self.sessions.remove(key);
            self.mutex.unlock(self.io);
            return err;
        };
        session.in_pool = true;
        session.refs = 2;
        self.live_sessions += 1;
        self.tasks.concurrent(self.io, readTask, .{session}) catch |err| {
            self.removeFromBucketLocked(session);
            session.in_pool = false;
            session.refs = 1;
            self.live_sessions -= 1;
            self.mutex.unlock(self.io);
            return err;
        };
        self.mutex.unlock(self.io);
        return session;
    }

    /// Returns a leased stream on an existing session or creates one within the
    /// upstream connection quotas. One dial per key is in flight at a time.
    pub fn acquire(
        self: *Pool,
        key: upstream.Key,
        endpoint: config.Endpoint,
        timeout_ms: u32,
        policy: ?tls.UpstreamPolicy,
        idle_ms: u32,
        cancel_client: ?*http2.Stream,
    ) !AcquireResult {
        while (true) {
            if (try self.tryAcquire(key)) |lease| return .{ .lease = lease };
            try self.dial_mutex.lock(self.io);
            defer self.dial_mutex.unlock(self.io);
            if (try self.tryAcquire(key)) |lease| return .{ .lease = lease };
            switch (self.upstream.acquire(key)) {
                .connection => |conn| self.upstream.release(key, conn, false),
                .capacity => return .capacity,
                .dial => {
                    const origin = self.dialOrigin(endpoint, timeout_ms, policy, cancel_client) catch |err| {
                        self.upstream.dialFailed(key);
                        return err;
                    };
                    _ = try self.addSession(key, origin, idle_ms);
                },
            }
        }
    }

    fn releaseStream(self: *Pool, session: *Session) void {
        self.mutex.lockUncancelable(self.io);
        std.debug.assert(session.active > 0);
        session.active -= 1;
        if ((session.retired or session.closed) and session.active == 0 and !session.closed) {
            session.link.closeSocket();
        }
        std.debug.assert(session.refs > 0);
        session.refs -= 1;
        const destroy = session.refs == 0;
        self.mutex.unlock(self.io);
        if (destroy) self.destroySession(session);
    }

    fn readTask(session: *Session) void {
        session.link.readLoop();
        session.owner.taskExited(session);
    }

    fn taskExited(self: *Pool, session: *Session) void {
        self.mutex.lockUncancelable(self.io);
        session.closed = true;
        if (session.in_pool) {
            self.removeFromBucketLocked(session);
            session.in_pool = false;
            session.retired = true;
            session.refs -= 1;
        }
        std.debug.assert(session.refs > 0);
        session.refs -= 1;
        const destroy = session.refs == 0;
        self.mutex.unlock(self.io);
        if (destroy) self.destroySession(session);
    }

    fn destroySession(self: *Pool, session: *Session) void {
        session.link.deinit();
        const origin = session.origin;
        const key = session.key;
        self.allocator.destroy(session);
        self.upstream.release(key, origin, false);
        self.mutex.lockUncancelable(self.io);
        self.live_sessions -= 1;
        if (self.live_sessions == 0) self.drained.broadcast(self.io);
        self.mutex.unlock(self.io);
    }
};
