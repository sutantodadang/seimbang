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

/// TLS policy belongs to one configuration generation; a reloaded generation
/// must never reuse a socket verified under the previous trust policy.
pub fn scopedToGeneration(key: Key, generation: u64) Key {
    var scoped = key;
    scoped.endpoint = std.hash.Wyhash.hash(key.endpoint, std.mem.asBytes(&generation));
    return scoped;
}

pub const Connection = struct {
    conn: http1.Conn,
    idle_since_ns: i96 = 0,
    next_idle: ?*Connection = null,
};

pub const AcquireResult = union(enum) {
    connection: *Connection,
    dial,
    capacity,
};

pub const Stats = struct {
    acquisitions: u64,
    lock_wait_ns: u64,
    scanned_pools: u64,
    idle_hits: u64,
    dials: u64,
    dial_failures: u64,
    capacity_rejections: u64,
    expired_idle: u64,
    endpoint_pools: usize,
    idle_connections: usize,
    open_connections: usize,
};

pub const Pools = struct {
    allocator: std.mem.Allocator,
    io: Io,
    max_open_per_group: usize,
    max_idle_per_endpoint: usize,
    max_open_total: usize,
    idle_timeout_ns: i96,

    mutex: Io.Mutex = .init,
    endpoints: std.AutoHashMapUnmanaged(Key, *EndpointPool) = .empty,
    group_open: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    open_total: usize = 0,
    acquisitions: u64 = 0,
    lock_wait_ns: u64 = 0,
    scanned_pools: u64 = 0,
    idle_hits: u64 = 0,
    dials: u64 = 0,
    dial_failures: u64 = 0,
    capacity_rejections: u64 = 0,
    expired_idle: u64 = 0,

    const EndpointPool = struct {
        key: Key,
        idle_head: ?*Connection = null,
        idle_count: usize = 0,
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
        var it = self.endpoints.valueIterator();
        while (it.next()) |pool_ptr| {
            const pool = pool_ptr.*;
            self.closeDetached(pool.idle_head);
            self.allocator.destroy(pool);
        }
        self.endpoints.deinit(self.allocator);
        self.group_open.deinit(self.allocator);
        self.* = undefined;
    }

    fn closeDetached(self: *Pools, list: ?*Connection) void {
        var cursor = list;
        while (cursor) |conn| {
            const next = conn.next_idle;
            conn.next_idle = null;
            conn.conn.close();
            self.allocator.destroy(conn);
            cursor = next;
        }
    }

    fn prependDetached(list: *?*Connection, conn: *Connection) void {
        conn.next_idle = list.*;
        list.* = conn;
    }

    fn findOrCreateLocked(self: *Pools, key: Key) !*EndpointPool {
        if (self.endpoints.get(key)) |pool| return pool;
        const gop = try self.group_open.getOrPut(self.allocator, key.group);
        if (!gop.found_existing) gop.value_ptr.* = 0;
        errdefer if (!gop.found_existing and gop.value_ptr.* == 0) {
            _ = self.group_open.remove(key.group);
        };
        const pool = try self.allocator.create(EndpointPool);
        errdefer self.allocator.destroy(pool);
        pool.* = .{ .key = key };
        try self.endpoints.put(self.allocator, key, pool);
        return pool;
    }

    fn groupOpenLocked(self: *const Pools, group: u64) usize {
        return self.group_open.get(group) orelse 0;
    }

    fn decrementOpenLocked(self: *Pools, pool: *EndpointPool) void {
        std.debug.assert(pool.open > 0);
        pool.open -= 1;
        self.open_total -= 1;
        const count = self.group_open.getPtr(pool.key.group).?;
        count.* -= 1;
        if (count.* == 0) _ = self.group_open.remove(pool.key.group);
    }

    fn pruneIfEmptyLocked(self: *Pools, pool: *EndpointPool) void {
        if (pool.open != 0 or pool.idle_head != null) return;
        _ = self.endpoints.remove(pool.key);
        self.allocator.destroy(pool);
    }

    /// Takes a live idle socket from the target endpoint only. Expired sockets
    /// are detached from the list for closing after the lock is released.
    fn takeIdleLocked(self: *Pools, key: Key, now: i96, detached: *?*Connection) ?*Connection {
        const pool = self.endpoints.get(key) orelse return null;
        while (pool.idle_head) |conn| {
            pool.idle_head = conn.next_idle;
            conn.next_idle = null;
            pool.idle_count -= 1;
            if (now - conn.idle_since_ns <= self.idle_timeout_ns) return conn;
            self.decrementOpenLocked(pool);
            self.expired_idle += 1;
            prependDetached(detached, conn);
        }
        self.pruneIfEmptyLocked(pool);
        return null;
    }

    /// Reclaims expired idle capacity from all endpoints. Runs only when the
    /// ordinary acquisition path would otherwise refuse eligible work.
    fn sweepExpiredLocked(self: *Pools, now: i96, detached: *?*Connection) void {
        var empty: std.ArrayList(Key) = .empty;
        defer empty.deinit(self.allocator);
        var it = self.endpoints.valueIterator();
        while (it.next()) |pool_ptr| {
            const pool = pool_ptr.*;
            self.scanned_pools += 1;
            var cursor = pool.idle_head;
            var kept: ?*Connection = null;
            var kept_count: usize = 0;
            while (cursor) |conn| {
                const next = conn.next_idle;
                conn.next_idle = null;
                if (now - conn.idle_since_ns <= self.idle_timeout_ns) {
                    conn.next_idle = kept;
                    kept = conn;
                    kept_count += 1;
                } else {
                    self.decrementOpenLocked(pool);
                    self.expired_idle += 1;
                    prependDetached(detached, conn);
                }
                cursor = next;
            }
            pool.idle_head = kept;
            pool.idle_count = kept_count;
            if (pool.open == 0 and pool.idle_head == null) empty.append(self.allocator, pool.key) catch {};
        }
        for (empty.items) |key| {
            if (self.endpoints.fetchRemove(key)) |removed| self.allocator.destroy(removed.value);
        }
    }

    pub fn acquire(self: *Pools, key: Key) AcquireResult {
        const now = Io.Timestamp.now(self.io, .awake).nanoseconds;
        var detached: ?*Connection = null;
        self.mutex.lockUncancelable(self.io);
        const locked_at = Io.Timestamp.now(self.io, .awake).nanoseconds;
        if (locked_at > now) self.lock_wait_ns += @intCast(locked_at - now);
        self.acquisitions += 1;
        if (self.takeIdleLocked(key, now, &detached)) |conn| {
            self.idle_hits += 1;
            self.mutex.unlock(self.io);
            self.closeDetached(detached);
            return .{ .connection = conn };
        }
        if (self.groupOpenLocked(key.group) >= self.max_open_per_group or
            self.open_total >= self.max_open_total)
        {
            self.sweepExpiredLocked(now, &detached);
        }
        if (self.groupOpenLocked(key.group) >= self.max_open_per_group or
            self.open_total >= self.max_open_total)
        {
            self.capacity_rejections += 1;
            self.mutex.unlock(self.io);
            self.closeDetached(detached);
            return .capacity;
        }
        const pool = self.findOrCreateLocked(key) catch {
            self.capacity_rejections += 1;
            self.mutex.unlock(self.io);
            self.closeDetached(detached);
            return .capacity;
        };
        pool.open += 1;
        self.open_total += 1;
        self.group_open.getPtr(key.group).?.* += 1;
        self.dials += 1;
        self.mutex.unlock(self.io);
        self.closeDetached(detached);
        return .dial;
    }

    /// The caller reserved a dial with `.dial` but connecting failed.
    pub fn dialFailed(self: *Pools, key: Key) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.dial_failures += 1;
        if (self.endpoints.get(key)) |pool| {
            self.decrementOpenLocked(pool);
            self.pruneIfEmptyLocked(pool);
        }
    }

    pub fn release(self: *Pools, key: Key, conn: *Connection, reusable: bool) void {
        if (reusable) {
            self.mutex.lockUncancelable(self.io);
            if (self.endpoints.get(key)) |pool| {
                if (pool.idle_count < self.max_idle_per_endpoint) {
                    conn.idle_since_ns = Io.Timestamp.now(self.io, .awake).nanoseconds;
                    conn.next_idle = pool.idle_head;
                    pool.idle_head = conn;
                    pool.idle_count += 1;
                    self.mutex.unlock(self.io);
                    return;
                }
            }
            self.mutex.unlock(self.io);
        }
        self.mutex.lockUncancelable(self.io);
        if (self.endpoints.get(key)) |pool| {
            self.decrementOpenLocked(pool);
            self.pruneIfEmptyLocked(pool);
        }
        self.mutex.unlock(self.io);
        conn.conn.close();
        self.allocator.destroy(conn);
    }

    pub fn openCount(self: *Pools, key: Key) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return if (self.endpoints.get(key)) |pool| pool.open else 0;
    }

    pub fn stats(self: *Pools) Stats {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        var idle_connections: usize = 0;
        var it = self.endpoints.valueIterator();
        while (it.next()) |pool_ptr| idle_connections += pool_ptr.*.idle_count;
        return .{
            .acquisitions = self.acquisitions,
            .lock_wait_ns = self.lock_wait_ns,
            .scanned_pools = self.scanned_pools,
            .idle_hits = self.idle_hits,
            .dials = self.dials,
            .dial_failures = self.dial_failures,
            .capacity_rejections = self.capacity_rejections,
            .expired_idle = self.expired_idle,
            .endpoint_pools = self.endpoints.count(),
            .idle_connections = idle_connections,
            .open_connections = self.open_total,
        };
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

test "dial failure, release, and reload scoping keep exact accounting" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var pools = try Pools.init(allocator, io, &.{}, .{
        .max_connections = 8,
        .max_upstream_per_group = 1,
        .max_idle_per_endpoint = 2,
        .idle_timeout_ms = 1000,
    });
    defer pools.deinit();

    const key_a = keyFor("shared", .{ .host = "127.0.0.1", .port = 1 });
    const key_b = keyFor("shared", .{ .host = "127.0.0.1", .port = 2 });
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(key_a));
    try std.testing.expectEqual(AcquireResult.capacity, pools.acquire(key_b));
    pools.dialFailed(key_a);
    try std.testing.expectEqual(@as(usize, 0), pools.openCount(key_a));
    try std.testing.expectEqual(@as(usize, 0), pools.groupOpenLocked(keyFor("shared", .{ .host = "127.0.0.1", .port = 3 }).group));
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(key_b));

    const address = try net.IpAddress.parse("127.0.0.1", 0);
    var server = try address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const connect_address = try net.IpAddress.parse("127.0.0.1", server.socket.address.getPort());
    const client = try connect_address.connect(io, .{ .mode = .stream });
    const server_side = try server.accept(io);
    defer server_side.close(io);
    const conn = try allocator.create(Connection);
    conn.* = .{ .conn = http1.Conn.init(io, client) };
    pools.release(key_b, conn, true);
    try std.testing.expectEqual(@as(usize, 1), pools.openCount(key_b));
    switch (pools.acquire(key_b)) {
        .connection => |hit| try std.testing.expectEqual(conn, hit),
        else => return error.TestUnexpectedResult,
    }
    pools.release(key_b, conn, false);
    try std.testing.expectEqual(@as(usize, 0), pools.openCount(key_b));
    const stats = pools.stats();
    try std.testing.expectEqual(@as(u64, 4), stats.acquisitions);
    try std.testing.expectEqual(@as(u64, 2), stats.dials);
    try std.testing.expectEqual(@as(u64, 1), stats.capacity_rejections);
    try std.testing.expectEqual(@as(u64, 1), stats.dial_failures);
    try std.testing.expectEqual(@as(u64, 1), stats.idle_hits);
    try std.testing.expectEqual(@as(usize, 0), stats.open_connections);
}

test "TLS pool keys are scoped to the policy generation" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var pools = try Pools.init(allocator, io, &.{}, .{
        .max_connections = 8,
        .max_upstream_per_group = 2,
        .max_idle_per_endpoint = 2,
        .idle_timeout_ms = 1000,
    });
    defer pools.deinit();

    const address = try net.IpAddress.parse("127.0.0.1", 0);
    var server = try address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const connect_address = try net.IpAddress.parse("127.0.0.1", server.socket.address.getPort());
    const base = keyFor("tls", .{ .host = "127.0.0.1", .port = 3 });
    const gen_one = scopedToGeneration(base, 1);
    const gen_two = scopedToGeneration(base, 2);
    try std.testing.expect(!std.meta.eql(gen_one, gen_two));

    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(gen_one));
    const client = try connect_address.connect(io, .{ .mode = .stream });
    const server_side = try server.accept(io);
    defer server_side.close(io);
    const conn = try allocator.create(Connection);
    conn.* = .{ .conn = http1.Conn.init(io, client) };
    pools.release(gen_one, conn, true);
    try std.testing.expectEqual(@as(usize, 1), pools.openCount(gen_one));

    // A reloaded generation dials a fresh socket and leaves the old generation idle.
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(gen_two));
    try std.testing.expectEqual(@as(usize, 1), pools.openCount(gen_one));
    try std.testing.expectEqual(@as(usize, 1), pools.openCount(gen_two));
    pools.dialFailed(gen_two);
    try std.testing.expectEqual(@as(usize, 1), pools.openCount(gen_one));
    try std.testing.expectEqual(@as(usize, 0), pools.openCount(gen_two));
}

test "global expiry reclaims capacity across endpoints" {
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
    const connect_address = try net.IpAddress.parse("127.0.0.1", server.socket.address.getPort());
    const client = try connect_address.connect(io, .{ .mode = .stream });
    const server_side = try server.accept(io);
    defer server_side.close(io);
    const key_a = keyFor("a", .{ .host = "127.0.0.1", .port = 1 });
    const key_b = keyFor("b", .{ .host = "127.0.0.1", .port = 2 });
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(key_a));
    const conn = try allocator.create(Connection);
    conn.* = .{ .conn = http1.Conn.init(io, client) };
    pools.release(key_a, conn, true);
    Io.sleep(io, Io.Duration.fromMilliseconds(40), .awake) catch {};
    try std.testing.expectEqual(AcquireResult.dial, pools.acquire(key_b));
    try std.testing.expectEqual(@as(usize, 0), pools.openCount(key_a));
    const stats = pools.stats();
    try std.testing.expectEqual(@as(u64, 1), stats.expired_idle);
    try std.testing.expect(stats.scanned_pools >= 1);
    pools.dialFailed(key_b);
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
