//! Endpoint eligibility: configured readiness combined with passive failures.
const std = @import("std");
const Io = std.Io;
const config = @import("config.zig");
const http1 = @import("http1.zig");
const netutil = @import("netutil.zig");
const tls = @import("tls.zig");

pub const EndpointStatus = struct {
    configured_ready: bool,
    locally_healthy: bool,
};

pub fn eligible(status: EndpointStatus) bool {
    return status.configured_ready and status.locally_healthy;
}

fn sameHealth(left: config.Health, right: config.Health) bool {
    return left.interval_ms == right.interval_ms and
        std.mem.eql(u8, left.path, right.path) and
        std.mem.eql(u8, left.grpc_service, right.grpc_service);
}

/// One bounded HTTP health check. Returns true for a 2xx/3xx response.
pub fn probeHttp(
    allocator: std.mem.Allocator,
    io: Io,
    host: []const u8,
    port: u16,
    path: []const u8,
    timeout_ms: u32,
    policy: ?tls.UpstreamPolicy,
    evented: bool,
) bool {
    const stream = netutil.connectHost(allocator, io, host, port, @min(timeout_ms, 5_000), evented) catch return false;
    var conn = http1.Conn.init(io, stream);
    defer conn.close();
    const timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(timeout_ms), .clock = .awake } };
    if (policy) |p| conn.transport = tls.Transport.connect(allocator, io, stream, p, timeout) catch return false;
    conn.writeFmt(timeout, "GET {s} HTTP/1.1\r\nHost: {s}\r\nConnection: close\r\n\r\n", .{ path, host }) catch return false;
    const response = conn.readResponse(timeout) catch return false;
    return response.status >= 200 and response.status < 400;
}

pub const passive_cooldown_ns: u64 = 2 * std.time.ns_per_s;

/// Per-generation eligibility for every endpoint of every group, flattened.
/// Updated by workers after connect failures; reads are lock-free per endpoint.
pub const Registry = struct {
    offsets: []usize,
    configured: []std.atomic.Value(bool),
    failed_until_ns: []std.atomic.Value(u64),
    now_ns: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator, groups: []const config.BackendGroup) !Registry {
        var total: usize = 0;
        for (groups) |g| total += g.endpoints.len;
        const offsets = try allocator.alloc(usize, groups.len + 1);
        errdefer allocator.free(offsets);
        const configured = try allocator.alloc(std.atomic.Value(bool), total);
        errdefer allocator.free(configured);
        const failed = try allocator.alloc(std.atomic.Value(u64), total);
        errdefer allocator.free(failed);
        var offset: usize = 0;
        for (groups, 0..) |g, i| {
            offsets[i] = offset;
            offset += g.endpoints.len;
            // Endpoints with active probes start unready until the first probe.
            for (configured[offsets[i]..offset]) |*ready| ready.* = .init(g.health.interval_ms == 0);
        }
        offsets[groups.len] = total;
        for (failed) |*slot| slot.* = .init(0);
        return .{ .offsets = offsets, .configured = configured, .failed_until_ns = failed };
    }

    pub fn deinit(self: *Registry, allocator: std.mem.Allocator) void {
        allocator.free(self.offsets);
        allocator.free(self.configured);
        allocator.free(self.failed_until_ns);
        self.* = undefined;
    }

    fn index(self: *const Registry, group: usize, endpoint: usize) usize {
        return self.offsets[group] + endpoint;
    }

    pub fn tick(self: *Registry, now_ns: u64) void {
        self.now_ns.store(now_ns, .monotonic);
    }

    pub fn eligibleEndpoint(self: *const Registry, group: usize, endpoint: usize) bool {
        const i = self.index(group, endpoint);
        return eligible(.{
            .configured_ready = self.configured[i].load(.monotonic),
            .locally_healthy = self.now_ns.load(.monotonic) >= self.failed_until_ns[i].load(.monotonic),
        });
    }

    pub fn setConfigured(self: *Registry, group: usize, endpoint: usize, ready: bool) void {
        self.configured[self.index(group, endpoint)].store(ready, .monotonic);
    }

    pub fn markFailure(self: *Registry, group: usize, endpoint: usize, now_ns: u64) void {
        self.failed_until_ns[self.index(group, endpoint)].store(now_ns + passive_cooldown_ns, .monotonic);
    }

    pub fn markSuccess(self: *Registry, group: usize, endpoint: usize) void {
        self.failed_until_ns[self.index(group, endpoint)].store(0, .monotonic);
    }

    /// Reloads keep readiness and cooldown for unchanged endpoints of matching groups.
    pub fn inherit(self: *Registry, previous: *const Registry, previous_groups: []const config.BackendGroup, groups: []const config.BackendGroup) void {
        for (groups, 0..) |group, group_index| {
            var previous_group_index: ?usize = null;
            for (previous_groups, 0..) |candidate, previous_index| {
                if (std.mem.eql(u8, candidate.name, group.name)) {
                    previous_group_index = previous_index;
                    break;
                }
            }
            const old_group_index = previous_group_index orelse continue;
            const previous_group = previous_groups[old_group_index];
            if (!sameHealth(previous_group.health, group.health)) continue;
            for (group.endpoints, 0..) |endpoint, endpoint_index| {
                for (previous_group.endpoints, 0..) |previous_endpoint, previous_endpoint_index| {
                    if (previous_endpoint.port != endpoint.port or !std.mem.eql(u8, previous_endpoint.host, endpoint.host)) continue;
                    self.configured[self.index(group_index, endpoint_index)].store(
                        previous.configured[previous.index(old_group_index, previous_endpoint_index)].load(.monotonic),
                        .monotonic,
                    );
                    self.failed_until_ns[self.index(group_index, endpoint_index)].store(
                        previous.failed_until_ns[previous.index(old_group_index, previous_endpoint_index)].load(.monotonic),
                        .monotonic,
                    );
                    break;
                }
            }
        }
    }

    pub fn eligibleCount(self: *const Registry, group: usize) usize {
        var count: usize = 0;
        for (self.offsets[group]..self.offsets[group + 1], 0..) |_, i| {
            if (self.eligibleEndpoint(group, i)) count += 1;
        }
        return count;
    }
};

test "health transition recovers after the cooldown" {
    var groups = [_]config.BackendGroup{.{
        .name = "origin",
        .endpoints = &.{.{ .host = "127.0.0.1", .port = 1 }},
    }};
    var reg = try Registry.init(std.testing.allocator, &groups);
    defer reg.deinit(std.testing.allocator);

    reg.tick(1000);
    try std.testing.expect(reg.eligibleEndpoint(0, 0));
    reg.markFailure(0, 0, 1000);
    try std.testing.expect(!reg.eligibleEndpoint(0, 0));
    reg.tick(1000 + passive_cooldown_ns);
    try std.testing.expect(reg.eligibleEndpoint(0, 0));
}

test "configured readiness overrides local health" {
    try std.testing.expect(!eligible(.{ .configured_ready = false, .locally_healthy = true }));
    try std.testing.expect(!eligible(.{ .configured_ready = true, .locally_healthy = false }));
    try std.testing.expect(eligible(.{ .configured_ready = true, .locally_healthy = true }));
}

test "registry carries unchanged endpoint eligibility across a reload" {
    const previous_groups = [_]config.BackendGroup{
        .{ .name = "old", .endpoints = &.{.{ .host = "127.0.0.1", .port = 1 }}, .health = .{ .path = "/", .interval_ms = 100 } },
        .{ .name = "origin", .endpoints = &.{ .{ .host = "127.0.0.1", .port = 2 }, .{ .host = "127.0.0.1", .port = 3 } }, .health = .{ .path = "/healthz", .interval_ms = 100 } },
    };
    var previous = try Registry.init(std.testing.allocator, &previous_groups);
    defer previous.deinit(std.testing.allocator);
    previous.setConfigured(1, 0, true);
    previous.tick(1000);
    previous.markFailure(1, 0, 1000);
    previous.setConfigured(1, 1, true);

    const groups = [_]config.BackendGroup{
        .{ .name = "origin", .endpoints = &.{ .{ .host = "127.0.0.1", .port = 3 }, .{ .host = "127.0.0.1", .port = 2 } }, .health = .{ .path = "/healthz", .interval_ms = 100 } },
    };
    var current = try Registry.init(std.testing.allocator, &groups);
    defer current.deinit(std.testing.allocator);
    current.inherit(&previous, &previous_groups, &groups);
    current.tick(1000);

    try std.testing.expect(current.eligibleEndpoint(0, 0));
    try std.testing.expect(!current.eligibleEndpoint(0, 1));
    current.tick(1000 + passive_cooldown_ns);
    try std.testing.expect(current.eligibleEndpoint(0, 1));
}
