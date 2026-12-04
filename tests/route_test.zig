//! Route table and selection behavior through the public module surface.
const std = @import("std");
const thebalancer = @import("thebalancer");
const config = thebalancer.config;
const route = thebalancer.route;
const health = thebalancer.health;

fn build(allocator: std.mem.Allocator, text: []const u8) !struct {
    cfg: config.Config,
    table: route.RouteTable,
    registry: health.Registry,
} {
    var cfg = try config.parse(allocator, text);
    errdefer cfg.deinit();
    const table = try route.RouteTable.compile(allocator, &cfg);
    errdefer {
        var t = table;
        t.deinit();
    }
    const registry = try health.Registry.init(allocator, cfg.groups);
    return .{ .cfg = cfg, .table = table, .registry = registry };
}

const fixture =
    \\{"schema_version":1,
    \\ "listeners":[{"name":"web","address":"127.0.0.1:0"}],
    \\ "routes":[
    \\  {"listener":"web","host":"*.example.com","backends":[{"group":"wild"}]},
    \\  {"listener":"web","host":"api.example.com","path_prefix":"/v1","backends":[{"group":"exact"}]},
    \\  {"listener":"web","path_prefix":"/api","backends":[{"group":"prefix"}]}],
    \\ "backend_groups":[
    \\  {"name":"wild","endpoints":["127.0.0.1:1"]},
    \\  {"name":"exact","endpoints":["127.0.0.1:2"]},
    \\  {"name":"prefix","endpoints":["127.0.0.1:3"]}]}
;

test "selection state rebinds when a reload adds groups" {
    var state = try route.SelectionState.init(std.testing.allocator, 1);
    defer state.deinit(std.testing.allocator);
    try state.bind(std.testing.allocator, 2, 3);
    try std.testing.expectEqual(@as(usize, 3), state.cursors.len);
    try std.testing.expectEqual(@as(u64, 2), state.generation);
    try state.bind(std.testing.allocator, 3, 3);
    try std.testing.expectEqual(@as(u64, 3), state.generation);
}

test "route precedence and path boundaries through the compiled table" {
    var built = try build(std.testing.allocator, fixture);
    defer {
        built.registry.deinit(std.testing.allocator);
        built.table.deinit();
        built.cfg.deinit();
    }

    const exact = built.table.match(0, .{ .host = "api.example.com", .path = "/v1/items" }).?;
    try std.testing.expectEqualStrings("api.example.com", built.table.routes[exact].host);

    const wild = built.table.match(0, .{ .host = "a.example.com", .path = "/v1/items" }).?;
    try std.testing.expectEqualStrings("*.example.com", built.table.routes[wild].host);

    const prefix = built.table.match(0, .{ .host = "other.test", .path = "/api/v2" }).?;
    try std.testing.expectEqualStrings("/api", built.table.routes[prefix].path_prefix);
    try std.testing.expect(built.table.match(0, .{ .host = "other.test", .path = "/apix" }) == null);

    // Encoded separators stay literal, so they cannot widen the /api prefix.
    try std.testing.expect(!route.validPathEncoding("/api%zz"));
    try std.testing.expect(built.table.match(0, .{ .host = "other.test", .path = "/api%2Fv2" }) == null);

    var cursors = [_]u32{ 0, 0, 0 };
    var state: route.SelectionState = .{ .cursors = &cursors };
    const sel = route.select(&state, built.cfg.groups, built.cfg.routes[2].backends, &built.registry, 0);
    try std.testing.expectEqual(@as(usize, 2), sel.endpoint.group);
}
