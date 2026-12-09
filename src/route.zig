//! Route matching and weighted endpoint selection.
const std = @import("std");
const config = @import("config.zig");
const health = @import("health.zig");

pub const RequestKey = struct {
    /// Request host without port, already lowercased.
    host: []const u8,
    /// Raw request path without query string. Percent escapes are not decoded.
    path: []const u8,
    service: ?[]const u8 = null,
    method: ?[]const u8 = null,
    headers: []const HeaderKey = &.{},
};

pub const HeaderKey = struct { name: []const u8, value: []const u8 };

pub const RouteId = u32;

pub const RouteTable = struct {
    allocator: std.mem.Allocator,
    routes: []const config.Route,
    /// Per-listener candidate order: most specific first.
    order: []u32,

    pub fn compile(allocator: std.mem.Allocator, cfg: *const config.Config) !RouteTable {
        const order = try allocator.alloc(u32, cfg.routes.len);
        for (order, 0..) |*slot, i| slot.* = @intCast(i);

        // Insertion sort keeps the deterministic precedence without extra deps.
        var i: usize = 1;
        while (i < order.len) : (i += 1) {
            const value = order[i];
            var j = i;
            while (j > 0 and less(cfg.routes[order[j - 1]], cfg.routes[value])) : (j -= 1) {
                order[j] = order[j - 1];
            }
            order[j] = value;
        }
        return .{ .allocator = allocator, .routes = cfg.routes, .order = order };
    }

    pub fn deinit(self: *RouteTable) void {
        self.allocator.free(self.order);
        self.* = undefined;
    }

    fn less(a: config.Route, b: config.Route) bool {
        // Strictly less specific means "a sorts after b".
        if (a.listener_index != b.listener_index) return a.listener_index > b.listener_index;
        const a_wild = isWildcard(a.host);
        const b_wild = isWildcard(b.host);
        if (a_wild != b_wild) return a_wild;
        if (a_wild and a.host.len != b.host.len) return a.host.len < b.host.len;
        if (a.grpc_route != b.grpc_route) return !a.grpc_route;
        if ((a.grpc_service == null) != (b.grpc_service == null)) return a.grpc_service == null;
        if ((a.grpc_method == null) != (b.grpc_method == null)) return a.grpc_method == null;
        if ((a.path_exact == null) != (b.path_exact == null)) return a.path_exact == null;
        const a_path_len = if (a.path_exact) |path| path.len else a.path_prefix.len;
        const b_path_len = if (b.path_exact) |path| path.len else b.path_prefix.len;
        if (a_path_len != b_path_len) return a_path_len < b_path_len;
        if (a.header_matches.len != b.header_matches.len) return a.header_matches.len < b.header_matches.len;
        return false;
    }

    pub fn match(self: *const RouteTable, listener_index: usize, key: RequestKey) ?RouteId {
        routes: for (self.order) |route_id| {
            const route = self.routes[route_id];
            if (route.listener_index != listener_index) continue;
            if (route.grpc_route and key.service == null) continue;
            if (!hostMatches(route.host, key.host)) continue;
            if (route.path_exact) |path| {
                if (!std.mem.eql(u8, path, key.path)) continue;
            } else if (!pathMatches(route.path_prefix, key.path)) continue;
            if (route.grpc_service) |service| if (!std.mem.eql(u8, service, key.service orelse continue)) continue;
            if (route.grpc_method) |method| if (!std.mem.eql(u8, method, key.method orelse continue)) continue;
            for (route.header_matches) |expected| {
                var found = false;
                for (key.headers) |actual| {
                    if (std.ascii.eqlIgnoreCase(actual.name, expected.name) and std.mem.eql(u8, actual.value, expected.value)) {
                        found = true;
                        break;
                    }
                }
                if (!found) continue :routes;
            }
            return route_id;
        }
        return null;
    }
};

fn isWildcard(host: []const u8) bool {
    return host.len > 2 and host[0] == '*';
}

fn eqlIgnoreCase(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    for (a, b) |x, y| if (std.ascii.toLower(x) != std.ascii.toLower(y)) return false;
    return true;
}

pub fn hostMatches(pattern: []const u8, host: []const u8) bool {
    if (std.mem.eql(u8, pattern, "*")) return true;
    if (!isWildcard(pattern)) return eqlIgnoreCase(pattern, host);
    // "*.example.com" matches any non-empty label prefix on a label boundary.
    const suffix = pattern[1..];
    return host.len > suffix.len and endsWithIgnoreCase(host, suffix);
}

fn endsWithIgnoreCase(haystack: []const u8, suffix: []const u8) bool {
    if (haystack.len < suffix.len) return false;
    return eqlIgnoreCase(haystack[haystack.len - suffix.len ..], suffix);
}

pub fn pathMatches(prefix: []const u8, path: []const u8) bool {
    if (prefix.len == 1 and prefix[0] == '/') return path.len > 0 and path[0] == '/';
    if (!std.mem.startsWith(u8, path, prefix)) return false;
    if (path.len == prefix.len) return true;
    return prefix[prefix.len - 1] == '/' or path[prefix.len] == '/';
}

/// Malformed percent escapes are rejected before routing; encoded separators
/// stay literal so they cannot widen a prefix match.
pub fn validPathEncoding(path: []const u8) bool {
    var i: usize = 0;
    while (i < path.len) : (i += 1) {
        if (path[i] != '%') continue;
        if (i + 2 >= path.len) return false;
        if (!std.ascii.isHex(path[i + 1]) or !std.ascii.isHex(path[i + 2])) return false;
        i += 2;
    }
    return true;
}

pub const EndpointRef = struct {
    group: usize,
    endpoint: usize,
};

pub const Selection = union(enum) {
    endpoint: EndpointRef,
    unavailable: usize,
};

pub const SelectionState = struct {
    cursors: []u32,
    generation: u64 = std.math.maxInt(u64),

    pub fn init(allocator: std.mem.Allocator, group_count: usize) !SelectionState {
        const cursors = try allocator.alloc(u32, group_count);
        @memset(cursors, 0);
        return .{ .cursors = cursors };
    }

    pub fn deinit(self: *SelectionState, allocator: std.mem.Allocator) void {
        allocator.free(self.cursors);
        self.* = undefined;
    }

    /// Cursors belong to one generation; a reload with a different group count
    /// must not index the old cursor array.
    pub fn bind(
        self: *SelectionState,
        allocator: std.mem.Allocator,
        generation: u64,
        group_count: usize,
    ) !void {
        if (self.generation == generation and self.cursors.len == group_count) return;
        const cursors = try allocator.alloc(u32, group_count);
        @memset(cursors, 0);
        allocator.free(self.cursors);
        self.cursors = cursors;
        self.generation = generation;
    }
};

/// Picks a weighted group, then round robin among that group's eligible endpoints.
/// A zero-weight group is never selected. Unavailable groups stay selected so
/// callers can report the canary instead of falling through to a healthy group.
pub fn select(
    state: *SelectionState,
    groups: []const config.BackendGroup,
    backends: []const config.WeightedGroup,
    registry: *const health.Registry,
    sample: u64,
) Selection {
    var total: u64 = 0;
    for (backends) |b| total += b.weight;
    if (total == 0) return .{ .unavailable = 0 };
    var roll = sample % total;
    var chosen: usize = 0;
    for (backends, 0..) |b, i| {
        if (roll < b.weight) {
            chosen = i;
            break;
        }
        roll -= b.weight;
    }
    const group_index = backends[chosen].group_index;
    const group = groups[group_index];
    if (group.endpoints.len == 0) return .{ .unavailable = group_index };

    const cursor = &state.cursors[group_index];
    var tried: usize = 0;
    while (tried < group.endpoints.len) : (tried += 1) {
        const endpoint = (cursor.* + tried) % group.endpoints.len;
        if (registry.eligibleEndpoint(group_index, endpoint)) {
            cursor.* = @intCast((endpoint + 1) % group.endpoints.len);
            return .{ .endpoint = .{ .group = group_index, .endpoint = endpoint } };
        }
    }
    return .{ .unavailable = group_index };
}

test "route host precedence, case and port normalization" {
    const cfg_text =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[
        \\  {"listener":"web","host":"*.example.com","backends":[{"group":"wild"}]},
        \\  {"listener":"web","host":"api.example.com","backends":[{"group":"exact"}]}],
        \\ "backend_groups":[
        \\  {"name":"wild","endpoints":["127.0.0.1:1"]},
        \\  {"name":"exact","endpoints":["127.0.0.1:2"]}]}
    ;
    var cfg = try config.parse(std.testing.allocator, cfg_text);
    defer cfg.deinit();
    var table = try RouteTable.compile(std.testing.allocator, &cfg);
    defer table.deinit();

    const exact = table.match(0, .{ .host = "api.example.com", .path = "/" }).?;
    try std.testing.expectEqualStrings("api.example.com", table.routes[exact].host);
    const wild = table.match(0, .{ .host = "www.example.com", .path = "/" }).?;
    try std.testing.expectEqualStrings("*.example.com", table.routes[wild].host);
    try std.testing.expect(table.match(0, .{ .host = "example.com", .path = "/" }) == null);
}

test "route prefix boundary" {
    try std.testing.expect(pathMatches("/api", "/api"));
    try std.testing.expect(pathMatches("/api", "/api/v1"));
    try std.testing.expect(!pathMatches("/api", "/apix"));
    try std.testing.expect(!pathMatches("/api", "/api2/v1"));
    try std.testing.expect(pathMatches("/", "/anything"));
}

test "encoded path never widens a prefix" {
    try std.testing.expect(!pathMatches("/api", "/api%2Fv1"));
    try std.testing.expect(!pathMatches("/api", "/ap%69/v1"));
    try std.testing.expect(validPathEncoding("/api%2Fv1"));
    try std.testing.expect(!validPathEncoding("/api%2"));
    try std.testing.expect(!validPathEncoding("/api%zz"));
}

test "weight distribution is deterministic" {
    const cfg_text =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[
        \\   {"group":"stable","weight":90},{"group":"canary","weight":10}]}],
        \\ "backend_groups":[
        \\   {"name":"stable","endpoints":["127.0.0.1:1"]},
        \\   {"name":"canary","endpoints":["127.0.0.1:2"]}]}
    ;
    var cfg = try config.parse(std.testing.allocator, cfg_text);
    defer cfg.deinit();
    var reg = try health.Registry.init(std.testing.allocator, cfg.groups);
    defer reg.deinit(std.testing.allocator);
    var state = try SelectionState.init(std.testing.allocator, cfg.groups.len);
    defer state.deinit(std.testing.allocator);

    var counts = [_]u32{ 0, 0 };
    var i: u64 = 0;
    while (i < 1000) : (i += 1) {
        const sel = select(&state, cfg.groups, cfg.routes[0].backends, &reg, i);
        counts[sel.endpoint.group] += 1;
    }
    try std.testing.expectEqual(@as(u32, 900), counts[0]);
    try std.testing.expectEqual(@as(u32, 100), counts[1]);
}

test "empty canary returns unavailable for its weighted share" {
    const cfg_text =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[
        \\   {"group":"stable","weight":90},{"group":"canary","weight":10}]}],
        \\ "backend_groups":[
        \\   {"name":"stable","endpoints":["127.0.0.1:1"]},
        \\   {"name":"canary","endpoints":[]}]}
    ;
    var cfg = try config.parse(std.testing.allocator, cfg_text);
    defer cfg.deinit();
    var reg = try health.Registry.init(std.testing.allocator, cfg.groups);
    defer reg.deinit(std.testing.allocator);
    var state = try SelectionState.init(std.testing.allocator, cfg.groups.len);
    defer state.deinit(std.testing.allocator);

    switch (select(&state, cfg.groups, cfg.routes[0].backends, &reg, 95)) {
        .endpoint => return error.TestUnexpectedResult,
        .unavailable => |group| try std.testing.expectEqual(@as(usize, 1), group),
    }
    // Zero weight selects nothing at all.
    const zero = [_]config.WeightedGroup{
        .{ .group = "stable", .group_index = 0, .weight = 0 },
        .{ .group = "canary", .group_index = 1, .weight = 0 },
    };
    switch (select(&state, cfg.groups, &zero, &reg, 0)) {
        .endpoint => return error.TestUnexpectedResult,
        .unavailable => {},
    }
}
