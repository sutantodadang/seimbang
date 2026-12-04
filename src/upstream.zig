//! Bounded upstream connection pools keyed by endpoint address and group.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const config = @import("config.zig");
const http1 = @import("http1.zig");
const netutil = @import("netutil.zig");
const tls = @import("tls.zig");

/// Identity of one upstream endpoint plus the group it belongs to. Hashes keep
/// reuse correct when a reloaded generation reorders or retargets endpoints.
pub const Key = struct {
    endpoint: u64,
    group: u64,
};

pub fn keyFor(group: []const u8, endpoint: config.Endpoint) Key {
    var endpoint_hasher = std.hash.Wyhash.init(0);
    endpoint_hasher.update(endpoint.host);
    endpoint_hasher.update(&.{ @truncate(endpoint.port), @truncate(endpoint.port >> 8) });
    return .{
        .endpoint = endpoint_hasher.final(),
        .group = std.hash.Wyhash.hash(0, group),
    };
}

pub const Connection = struct {
    conn: http1.Conn,
    idle_since_ns: i96 = 0,
};

pub const AcquireResult = union(enum) {
    connection: *Connection,
    dial,
    capacity,
};

pub const Pools = struct {
    allocator: std.mem.Allocator,
    io: Io,
    max_open_per_group: usize,
    max_idle_per_endpoint: usize,
    max_open_total: usize,
    idle_timeout_ns: i96,

    mutex: Io.Mutex = .init,
    endpoints: std.ArrayList(EndpointPool) = .empty,
    open_total: usize = 0,

    const EndpointPool = struct {
        key: Key,
        idle: std.ArrayList(*Connection) = .empty,
        open: usize = 0,
    };

    pub fn init(
        allocator: std.mem.Allocator,
        io: Io,
        groups: []const config.BackendGroup,
        limits: config.Limits,
    ) !Pools {
        _ = groups;
        return .{
            .allocator = allocator,
            .io = io,
            .max_open_per_group = limits.max_upstream_per_group,
            .max_idle_per_endpoint = limits.max_idle_per_endpoint,
            .max_open_total = limits.max_connections,
            .idle_timeout_ns = Io.Duration.fromMilliseconds(limits.idle_timeout_ms).nanoseconds,
        };
    }

    pub fn deinit(self: *Pools) void {
        for (self.endpoints.items) |*pool| self.destroyPool(pool);
        self.endpoints.deinit(self.allocator);
        self.* = undefined;
    }

    fn destroyPool(self: *Pools, pool: *EndpointPool) void {
        for (pool.idle.items) |conn| {
            conn.conn.close();
            self.allocator.destroy(conn);
        }
        pool.idle.deinit(self.allocator);
    }

    fn find(self: *Pools, key: Key) ?*EndpointPool {
        for (self.endpoints.items) |*pool| {
            if (pool.key.endpoint == key.endpoint and pool.key.group == key.group) return pool;
        }
        return null;
    }

    /// Drops expired idle sockets and prunes empty pools so reload churn does
    /// not keep old endpoints in the global quota forever.
    fn sweepLocked(self: *Pools, now: i96) void {
        var i: usize = 0;
        while (i < self.endpoints.items.len) {
            const pool = &self.endpoints.items[i];
            var idle_index: usize = 0;
            while (idle_index < pool.idle.items.len) {
                const conn = pool.idle.items[idle_index];
                if (now - conn.idle_since_ns <= self.idle_timeout_ns) {
                    idle_index += 1;
                    continue;
                }
                _ = pool.idle.swapRemove(idle_index);
                conn.conn.close();
                self.allocator.destroy(conn);
                pool.open -= 1;
                self.open_total -= 1;
            }
            if (pool.open == 0 and pool.idle.items.len == 0) {
                self.destroyPool(pool);
                _ = self.endpoints.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    fn groupOpenLocked(self: *const Pools, group: u64) usize {
        var count: usize = 0;
        for (self.endpoints.items) |pool| {
            if (pool.key.group == group) count += pool.open;
        }
        return count;
    }

    fn findOrCreateLocked(self: *Pools, key: Key) !*EndpointPool {
        if (self.find(key)) |pool| return pool;
        try self.endpoints.append(self.allocator, .{ .key = key });
        return &self.endpoints.items[self.endpoints.items.len - 1];
    }

    pub fn acquire(self: *Pools, key: Key) AcquireResult {
        const now = Io.Timestamp.now(self.io, .awake).nanoseconds;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.sweepLocked(now);
        const pool = self.findOrCreateLocked(key) catch return .capacity;
        while (pool.idle.pop()) |conn| {
            if (now - conn.idle_since_ns <= self.idle_timeout_ns) {
                return .{ .connection = conn };
            }
            self.open_total -= 1;
            pool.open -= 1;
            conn.conn.close();
            self.allocator.destroy(conn);
        }
        if (self.groupOpenLocked(key.group) >= self.max_open_per_group or
            self.open_total >= self.max_open_total)
        {
            return .capacity;
        }
        pool.open += 1;
        self.open_total += 1;
        return .dial;
    }

    /// The caller reserved a dial with `.dial` but connecting failed.
    pub fn dialFailed(self: *Pools, key: Key) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.find(key)) |pool| {
            pool.open -= 1;
            self.open_total -= 1;
        }
    }

    pub fn release(self: *Pools, key: Key, conn: *Connection, reusable: bool) void {
        if (reusable) {
            self.mutex.lockUncancelable(self.io);
            if (self.find(key)) |pool| {
                if (pool.idle.items.len < self.max_idle_per_endpoint) {
                    conn.idle_since_ns = Io.Timestamp.now(self.io, .awake).nanoseconds;
                    if (pool.idle.append(self.allocator, conn)) |_| {
                        self.mutex.unlock(self.io);
                        return;
                    } else |_| {}
                }
            }
            self.mutex.unlock(self.io);
        }
        conn.conn.close();
        self.allocator.destroy(conn);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.find(key)) |pool| {
            pool.open -= 1;
            self.open_total -= 1;
        }
    }

    pub fn openCount(self: *Pools, key: Key) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return if (self.find(key)) |pool| pool.open else 0;
    }
};

test "expired idle sockets leave the global quota" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var pools = try Pools.init(allocator, io, &.{}, .{
        .max_connections = 1,
        .max_upstream_per_group = 4,
        .max_idle_per_endpoint = 4,
        .idle_timeout_ms = 20,
    });
    defer pools.deinit();

    const address = try net.IpAddress.parse("127.0.0.1", 0);
    var server = try address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.getPort();
    const connect_address = try net.IpAddress.parse("127.0.0.1", port);
    const client = try connect_address.connect(io, .{ .mode = .stream });
    const server_side = try server.accept(io);
    defer server_side.close(io);

    const endpoint_a: config.Endpoint = .{ .host = "127.0.0.1", .port = port };
    const key_a = keyFor("a", endpoint_a);
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(key_a));
    const conn = try allocator.create(Connection);
    conn.* = .{ .conn = http1.Conn.init(io, client) };
    pools.release(key_a, conn, true);
    try std.testing.expectEqual(@as(usize, 1), pools.openCount(key_a));

    Io.sleep(io, Io.Duration.fromMilliseconds(40), .awake) catch {};
    const key_b = keyFor("b", .{ .host = "127.0.0.1", .port = port + 1 });
    switch (pools.acquire(key_b)) {
        .dial => {},
        else => return error.TestUnexpectedResult,
    }
}

test "quota is enforced per group across endpoints" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var pools = try Pools.init(allocator, io, &.{}, .{
        .max_connections = 8,
        .max_upstream_per_group = 1,
        .max_idle_per_endpoint = 4,
        .idle_timeout_ms = 1000,
    });
    defer pools.deinit();

    const key_a = keyFor("shared", .{ .host = "127.0.0.1", .port = 1 });
    const key_b = keyFor("shared", .{ .host = "127.0.0.1", .port = 2 });
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(key_a));
    try std.testing.expectEqual(AcquireResult.capacity, pools.acquire(key_b));
    pools.dialFailed(key_a);
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(key_b));
}

/// Resolve and dial an upstream endpoint, optionally verifying its TLS identity.
pub fn dial(
    allocator: std.mem.Allocator,
    io: Io,
    endpoint: config.Endpoint,
    timeout_ms: u32,
    policy: ?tls.UpstreamPolicy,
    evented: bool,
) !*Connection {
    const stream = try netutil.connectHost(allocator, io, endpoint.host, endpoint.port, timeout_ms, evented);
    errdefer stream.close(io);
    netutil.disableNagle(stream);
    const conn = try allocator.create(Connection);
    errdefer allocator.destroy(conn);
    conn.* = .{ .conn = http1.Conn.init(io, stream) };
    if (policy) |p| conn.conn.transport = try tls.Transport.connect(allocator, io, stream, p, http1.timeoutMs(timeout_ms));
    return conn;
}
