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

const HostContext = struct {
    pub fn hash(_: HostContext, text: []const u8) u64 {
        var hasher = std.hash.Wyhash.init(0);
        for (text) |byte| hasher.update(&.{std.ascii.toLower(byte)});
        return hasher.final();
    }

    pub fn eql(_: HostContext, a: []const u8, b: []const u8) bool {
        return std.ascii.eqlIgnoreCase(a, b);
    }
};

const HostLists = std.HashMapUnmanaged([]const u8, std.ArrayListUnmanaged(u32), HostContext, 80);
const ListenerIndex = struct {
    exact: HostLists = .empty,
    wildcard: HostLists = .empty,
    any: std.ArrayListUnmanaged(u32) = .empty,

    fn deinit(self: *ListenerIndex, allocator: std.mem.Allocator) void {
        var exact_it = self.exact.valueIterator();
        while (exact_it.next()) |list| list.deinit(allocator);
        self.exact.deinit(allocator);
        var wildcard_it = self.wildcard.valueIterator();
        while (wildcard_it.next()) |list| list.deinit(allocator);
        self.wildcard.deinit(allocator);
        self.any.deinit(allocator);
        self.* = undefined;
    }
};

const indexed_route_threshold = 64;

pub const RouteTable = struct {
    allocator: std.mem.Allocator,
    routes: []const config.Route,
    /// Per-listener candidate order: most specific first.
    order: []u32,
    ranks: []u32 = &.{},
    listeners: []ListenerIndex = &.{},

    pub fn compile(allocator: std.mem.Allocator, cfg: *const config.Config) !RouteTable {
        const order = try allocator.alloc(u32, cfg.routes.len);
        errdefer allocator.free(order);
        for (order, 0..) |*slot, i| slot.* = @intCast(i);

        // Stable O(n log n) sort keeps equal rules in configuration order.
        std.mem.sort(u32, order, @as(*const config.Config, cfg), struct {
            fn before(conf: *const config.Config, a: u32, b: u32) bool {
                return less(conf.routes[b], conf.routes[a]);
            }
        }.before);
        var table: RouteTable = .{ .allocator = allocator, .routes = cfg.routes, .order = order };
        errdefer table.deinit();
        if (cfg.routes.len < indexed_route_threshold or cfg.listeners.len == 0) return table;

        const ranks = try allocator.alloc(u32, cfg.routes.len);
        errdefer allocator.free(ranks);
        for (order, 0..) |id, rank| ranks[id] = @intCast(rank);
        const listeners = try allocator.alloc(ListenerIndex, cfg.listeners.len);
        for (listeners) |*listener| listener.* = .{};
        errdefer {
            for (listeners) |*listener| listener.deinit(allocator);
            allocator.free(listeners);
        }
        for (order) |id| {
            const route = cfg.routes[id];
            const index = &listeners[route.listener_index];
            if (std.mem.eql(u8, route.host, "*")) {
                try index.any.append(allocator, id);
            } else if (isWildcard(route.host)) {
                const gop = try index.wildcard.getOrPut(allocator, route.host[1..]);
                if (!gop.found_existing) gop.value_ptr.* = .empty;
                try gop.value_ptr.append(allocator, id);
            } else {
                const gop = try index.exact.getOrPut(allocator, route.host);
                if (!gop.found_existing) gop.value_ptr.* = .empty;
                try gop.value_ptr.append(allocator, id);
            }
        }
        table.ranks = ranks;
        table.listeners = listeners;
        return table;
    }

    pub fn deinit(self: *RouteTable) void {
        if (self.ranks.len != 0) self.allocator.free(self.ranks);
        for (self.listeners) |*listener| listener.deinit(self.allocator);
        if (self.listeners.len != 0) self.allocator.free(self.listeners);
        self.allocator.free(self.order);
        self.* = undefined;
    }

    pub fn usesHostIndex(self: *const RouteTable) bool {
        return self.listeners.len != 0;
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
        if (self.usesHostIndex() and listener_index < self.listeners.len) {
            return self.matchIndexed(listener_index, key);
        }
        return self.matchLinear(listener_index, key);
    }

    fn matchLinear(self: *const RouteTable, listener_index: usize, key: RequestKey) ?RouteId {
        for (self.order) |route_id| {
            if (routeMatches(self.routes[route_id], listener_index, key)) return route_id;
        }
        return null;
    }

    fn matchIndexed(self: *const RouteTable, listener_index: usize, key: RequestKey) ?RouteId {
        const index = &self.listeners[listener_index];
        const Source = struct { items: []const u32, position: usize = 0 };
        const max_sources = 16;
        var sources: [max_sources]Source = undefined;
        var source_count: usize = 0;
        if (index.exact.get(key.host)) |items| {
            if (items.items.len != 0) {
                if (source_count == max_sources) return self.matchLinear(listener_index, key);
                sources[source_count] = .{ .items = items.items };
                source_count += 1;
            }
        }
        if (index.any.items.len != 0) {
            if (source_count == max_sources) return self.matchLinear(listener_index, key);
            sources[source_count] = .{ .items = index.any.items };
            source_count += 1;
        }
        var suffix_start: usize = 0;
        while (std.mem.indexOfScalarPos(u8, key.host, suffix_start, '.')) |dot| : (suffix_start = dot + 1) {
            if (index.wildcard.get(key.host[dot..])) |items| {
                if (items.items.len != 0) {
                    if (source_count == max_sources) return self.matchLinear(listener_index, key);
                    sources[source_count] = .{ .items = items.items };
                    source_count += 1;
                }
            }
        }
        while (true) {
            var best_source: ?usize = null;
            var best_rank: u32 = std.math.maxInt(u32);
            for (sources[0..source_count], 0..) |source, source_index| {
                if (source.position >= source.items.len) continue;
                const rank = self.ranks[source.items[source.position]];
                if (rank < best_rank) {
                    best_rank = rank;
                    best_source = source_index;
                }
            }
            const selected = best_source orelse return null;
            const route_id = sources[selected].items[sources[selected].position];
            sources[selected].position += 1;
            if (routeMatches(self.routes[route_id], listener_index, key)) return route_id;
        }
    }
};

fn routeMatches(route: config.Route, listener_index: usize, key: RequestKey) bool {
    if (route.listener_index != listener_index) return false;
    if (route.grpc_route and key.service == null) return false;
    if (!hostMatches(route.host, key.host)) return false;
    if (route.path_exact) |path| {
        if (!std.mem.eql(u8, path, key.path)) return false;
    } else if (!pathMatches(route.path_prefix, key.path)) return false;
    if (route.grpc_service) |service| if (!std.mem.eql(u8, service, key.service orelse return false)) return false;
    if (route.grpc_method) |method| if (!std.mem.eql(u8, method, key.method orelse return false)) return false;
    for (route.header_matches) |expected| {
        var found = false;
        for (key.headers) |actual| {
            if (std.ascii.eqlIgnoreCase(actual.name, expected.name) and std.mem.eql(u8, actual.value, expected.value)) {
                found = true;
                break;
            }
        }
        if (!found) return false;
    }
    return true;
}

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
    /// Small group tables keep per-connection selection state off the heap.
    pub const inline_capacity = 16;
    fixed: [inline_capacity]u32 = @splat(0),
    heap: ?[]u32 = null,
    count: usize = 0,
    generation: u64 = 0,

    pub fn init(allocator: std.mem.Allocator, group_count: usize) !SelectionState {
        if (group_count <= inline_capacity) return .{ .count = group_count };
        const cursors = try allocator.alloc(u32, group_count);
        @memset(cursors, 0);
        return .{ .heap = cursors, .count = group_count };
    }

    pub fn deinit(self: *SelectionState, allocator: std.mem.Allocator) void {
        if (self.heap) |cursors| allocator.free(cursors);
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
        if (self.generation == generation and self.count == group_count) return;
        if (group_count <= inline_capacity) {
            if (self.heap) |cursors| {
                allocator.free(cursors);
                self.heap = null;
            }
            @memset(self.fixed[0..group_count], 0);
        } else if (self.heap) |cursors| {
            if (cursors.len != group_count) {
                allocator.free(cursors);
                self.heap = null;
                const fresh = try allocator.alloc(u32, group_count);
                @memset(fresh, 0);
                self.heap = fresh;
            } else {
                @memset(cursors, 0);
            }
        } else {
            const cursors = try allocator.alloc(u32, group_count);
            @memset(cursors, 0);
            self.heap = cursors;
        }
        self.count = group_count;
        self.generation = generation;
    }

    fn cursor(self: *SelectionState, group_index: usize) *u32 {
        if (self.heap) |cursors| return &cursors[group_index];
        return &self.fixed[group_index];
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

    const cursor = state.cursor(group_index);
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

test "indexed host lookup preserves route precedence on large tables" {
    var text: [65536]u8 = undefined;
    var used: usize = 0;
    const append = struct {
        fn write(out: []u8, at: *usize, comptime fmt: []const u8, args: anytype) !void {
            const written = try std.fmt.bufPrint(out[at.*..], fmt, args);
            at.* += written.len;
        }
    };
    try append.write(&text, &used, "{{\"schema_version\":1,\"listeners\":[{{\"name\":\"web\",\"address\":\"127.0.0.1:0\"}}],\"routes\":[", .{});
    var index: usize = 0;
    while (index < 70) : (index += 1) {
        try append.write(&text, &used, "{{\"listener\":\"web\",\"host\":\"filler{d}.test\",\"path_prefix\":\"/\",\"backends\":[{{\"group\":\"core\"}}]}},", .{index});
    }
    try append.write(&text, &used,
        \\{{"listener":"web","host":"*","path_prefix":"/fallback","backends":[{{"group":"core"}}]}},
        \\{{"listener":"web","host":"*","path_prefix":"/any","backends":[{{"group":"any_path"}}]}},
        \\{{"listener":"web","host":"*.example.com","path_prefix":"/api","backends":[{{"group":"wild_api"}}]}},
        \\{{"listener":"web","host":"*.deep.example.com","path_prefix":"/","backends":[{{"group":"deep_wild"}}]}},
        \\{{"listener":"web","host":"api.example.com","path_prefix":"/api","backends":[{{"group":"exact_api"}}]}},
        \\{{"listener":"web","host":"api.example.com","path_prefix":"/longer","backends":[{{"group":"exact_long"}}]}},
        \\{{"listener":"web","host":"api.example.com","path_prefix":"/hdr","header_matches":[{{"name":"x-tier","value":"gold"}}],"backends":[{{"group":"gold"}}]}},
        \\{{"listener":"web","host":"api.example.com","path_prefix":"/hdr","backends":[{{"group":"plain"}}]}},
        \\{{"listener":"web","host":"api.example.com","path_prefix":"/grpc","backends":[{{"group":"http_grpc"}}]}},
        \\{{"listener":"web","host":"api.example.com","path_prefix":"/grpc","grpc_route":true,"grpc_service":"pkg.Service","grpc_method":"Call","backends":[{{"group":"grpc_route"}}]}}
        \\],"backend_groups":[
        \\{{"name":"core","endpoints":["127.0.0.1:1"]}},{{"name":"any_path","endpoints":["127.0.0.1:1"]}},
        \\{{"name":"wild_api","endpoints":["127.0.0.1:1"]}},{{"name":"deep_wild","endpoints":["127.0.0.1:1"]}},
        \\{{"name":"exact_api","endpoints":["127.0.0.1:1"]}},{{"name":"exact_long","endpoints":["127.0.0.1:1"]}},
        \\{{"name":"gold","endpoints":["127.0.0.1:1"]}},{{"name":"plain","endpoints":["127.0.0.1:1"]}},
        \\{{"name":"http_grpc","endpoints":["127.0.0.1:1"]}},{{"name":"grpc_route","endpoints":["127.0.0.1:1"]}}]}}
    , .{});
    var cfg = try config.parse(std.testing.allocator, text[0..used]);
    defer cfg.deinit();
    var table = try RouteTable.compile(std.testing.allocator, &cfg);
    defer table.deinit();
    try std.testing.expect(table.usesHostIndex());

    const check = struct {
        fn group(t: *const RouteTable, c: *const config.Config, host: []const u8, path: []const u8, headers: []const HeaderKey) []const u8 {
            const id = t.match(0, .{ .host = host, .path = path, .headers = headers }) orelse return "<missing>";
            return c.groups[c.routes[id].backends[0].group_index].name;
        }
    }.group;
    try std.testing.expectEqualStrings("exact_api", check(&table, &cfg, "api.example.com", "/api/x", &.{}));
    try std.testing.expectEqualStrings("exact_long", check(&table, &cfg, "api.example.com", "/longer/x", &.{}));
    try std.testing.expectEqualStrings("deep_wild", check(&table, &cfg, "a.deep.example.com", "/x", &.{}));
    try std.testing.expectEqualStrings("wild_api", check(&table, &cfg, "other.example.com", "/api/x", &.{}));
    try std.testing.expectEqualStrings("any_path", check(&table, &cfg, "unknown.test", "/any/x", &.{}));
    try std.testing.expectEqualStrings("core", check(&table, &cfg, "unknown.test", "/fallback/x", &.{}));
    try std.testing.expectEqualStrings("<missing>", check(&table, &cfg, "unknown.test", "/other", &.{}));
    try std.testing.expectEqualStrings("gold", check(&table, &cfg, "api.example.com", "/hdr/x", &.{.{ .name = "X-Tier", .value = "gold" }}));
    try std.testing.expectEqualStrings("plain", check(&table, &cfg, "api.example.com", "/hdr/x", &.{.{ .name = "x-tier", .value = "silver" }}));
    try std.testing.expectEqualStrings("http_grpc", check(&table, &cfg, "api.example.com", "/grpc/x", &.{}));
    const grpc_id = table.match(0, .{ .host = "api.example.com", .path = "/grpc", .service = "pkg.Service", .method = "Call" }).?;
    try std.testing.expectEqualStrings("grpc_route", cfg.groups[cfg.routes[grpc_id].backends[0].group_index].name);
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
