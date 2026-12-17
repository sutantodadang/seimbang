//! Route table and selection behavior through the public module surface.
const std = @import("std");
const seimbang = @import("seimbang");
const config = seimbang.config;
const route = seimbang.route;
const health = seimbang.health;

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
    \\  {"listener":"web","host":"api.example.com","path_exact":"/v1/items","backends":[{"group":"exact_path"}]},
    \\  {"listener":"web","path_prefix":"/api","backends":[{"group":"prefix"}]}],
    \\ "backend_groups":[
    \\  {"name":"wild","endpoints":["127.0.0.1:1"]},
    \\  {"name":"exact","endpoints":["127.0.0.1:2"]},
    \\  {"name":"prefix","endpoints":["127.0.0.1:3"]},
    \\  {"name":"exact_path","endpoints":["127.0.0.1:4"]}]}
;

test "selection state rebinds when a reload adds groups" {
    var state = try route.SelectionState.init(std.testing.allocator, 1);
    defer state.deinit(std.testing.allocator);
    try state.bind(std.testing.allocator, 2, 3);
    try std.testing.expectEqual(@as(usize, 3), state.count);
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
    try std.testing.expectEqualStrings("/v1/items", built.table.routes[exact].path_exact.?);
    const prefix_exact_host = built.table.match(0, .{ .host = "api.example.com", .path = "/v1/other" }).?;
    try std.testing.expectEqualStrings("/v1", built.table.routes[prefix_exact_host].path_prefix);

    const wild = built.table.match(0, .{ .host = "a.example.com", .path = "/v1/items" }).?;
    try std.testing.expectEqualStrings("*.example.com", built.table.routes[wild].host);

    const prefix = built.table.match(0, .{ .host = "other.test", .path = "/api/v2" }).?;
    try std.testing.expectEqualStrings("/api", built.table.routes[prefix].path_prefix);
    try std.testing.expect(built.table.match(0, .{ .host = "other.test", .path = "/apix" }) == null);

    // Encoded separators stay literal, so they cannot widen the /api prefix.
    try std.testing.expect(!route.validPathEncoding("/api%zz"));
    try std.testing.expect(built.table.match(0, .{ .host = "other.test", .path = "/api%2Fv2" }) == null);

    var state = try route.SelectionState.init(std.testing.allocator, built.cfg.groups.len);
    defer state.deinit(std.testing.allocator);
    const sel = route.select(&state, built.cfg.groups, built.cfg.routes[3].backends, &built.registry, 0);
    try std.testing.expectEqual(@as(usize, 2), sel.endpoint.group);
}

test "prefix ending in slash matches descendants without matching parent" {
    const input =
        \\{"schema_version":1,"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\"routes":[{"listener":"web","path_prefix":"/api/","backends":[{"group":"origin"}]}],
        \\"backend_groups":[{"name":"origin","endpoints":["127.0.0.1:1"]}]}
    ;
    var built = try build(std.testing.allocator, input);
    defer {
        built.registry.deinit(std.testing.allocator);
        built.table.deinit();
        built.cfg.deinit();
    }
    try std.testing.expect(built.table.match(0, .{ .host = "api.test", .path = "/api/" }) != null);
    try std.testing.expect(built.table.match(0, .{ .host = "api.test", .path = "/api/v2" }) != null);
    try std.testing.expect(built.table.match(0, .{ .host = "api.test", .path = "/api" }) == null);
    try std.testing.expect(built.table.match(0, .{ .host = "api.test", .path = "/apix" }) == null);
}

test "route without backend refs matches and selects unavailable" {
    const input =
        \\{"schema_version":1,"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\"routes":[{"listener":"web","path_prefix":"/empty","backends":[]}],"backend_groups":[]}
    ;
    var built = try build(std.testing.allocator, input);
    defer {
        built.registry.deinit(std.testing.allocator);
        built.table.deinit();
        built.cfg.deinit();
    }
    const id = built.table.match(0, .{ .host = "api.test", .path = "/empty" }).?;
    var state = try route.SelectionState.init(std.testing.allocator, 0);
    defer state.deinit(std.testing.allocator);
    switch (route.select(&state, built.cfg.groups, built.cfg.routes[id].backends, &built.registry, 0)) {
        .endpoint => return error.TestUnexpectedResult,
        .unavailable => {},
    }
}

test "HTTP header exact matches select the most specific route" {
    const input =
        \\{"schema_version":1,"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\"routes":[
        \\{"listener":"web","path_prefix":"/","header_matches":[{"name":"x-tier","value":"gold"}],"backends":[{"group":"gold"}]},
        \\{"listener":"web","path_prefix":"/","backends":[{"group":"default"}]}],
        \\"backend_groups":[{"name":"gold","endpoints":["127.0.0.1:1"]},{"name":"default","endpoints":["127.0.0.1:2"]}]}
    ;
    var built = try build(std.testing.allocator, input);
    defer {
        built.registry.deinit(std.testing.allocator);
        built.table.deinit();
        built.cfg.deinit();
    }
    const matched = built.table.match(0, .{ .host = "api.test", .path = "/", .headers = &.{.{ .name = "X-Tier", .value = "gold" }} }).?;
    try std.testing.expectEqualStrings("gold", built.cfg.groups[built.cfg.routes[matched].backends[0].group_index].name);
    const fallback = built.table.match(0, .{ .host = "api.test", .path = "/", .headers = &.{.{ .name = "x-tier", .value = "silver" }} }).?;
    try std.testing.expectEqualStrings("default", built.cfg.groups[built.cfg.routes[fallback].backends[0].group_index].name);
}

test "HTTP and generic gRPC catchalls stay on separate protocols" {
    const input =
        \\{"schema_version":1,"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\"routes":[
        \\{"listener":"web","backends":[{"group":"http"}]},
        \\{"listener":"web","grpc_route":true,"backends":[{"group":"grpc"}]}],
        \\"backend_groups":[{"name":"http","endpoints":["127.0.0.1:1"]},{"name":"grpc","protocol":"h2c","endpoints":["127.0.0.1:2"]}]}
    ;
    var built = try build(std.testing.allocator, input);
    defer {
        built.registry.deinit(std.testing.allocator);
        built.table.deinit();
        built.cfg.deinit();
    }

    const http_id = built.table.match(0, .{ .host = "api.test", .path = "/" }).?;
    const grpc_id = built.table.match(0, .{ .host = "api.test", .path = "/", .service = "pkg.Service", .method = "Call" }).?;
    try std.testing.expect(!built.cfg.routes[http_id].grpc_route);
    try std.testing.expect(built.cfg.routes[grpc_id].grpc_route);
    try std.testing.expectEqualStrings("http", built.cfg.groups[built.cfg.routes[http_id].backends[0].group_index].name);
    try std.testing.expectEqualStrings("grpc", built.cfg.groups[built.cfg.routes[grpc_id].backends[0].group_index].name);
}

test "unmatched GRPCRoute falls back to HTTP route" {
    const input =
        \\{"schema_version":1,"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\"routes":[
        \\{"listener":"web","backends":[{"group":"http"}]},
        \\{"listener":"web","grpc_service":"pkg.Service","grpc_method":"Call","backends":[{"group":"grpc"}]}],
        \\"backend_groups":[{"name":"http","endpoints":["127.0.0.1:1"]},{"name":"grpc","protocol":"h2c","endpoints":["127.0.0.1:2"]}]}
    ;
    var built = try build(std.testing.allocator, input);
    defer {
        built.registry.deinit(std.testing.allocator);
        built.table.deinit();
        built.cfg.deinit();
    }

    const grpc_id = built.table.match(0, .{ .host = "api.test", .path = "/", .service = "pkg.Service", .method = "Call" }).?;
    const fallback_id = built.table.match(0, .{ .host = "api.test", .path = "/", .service = "other.Service", .method = "Call" }).?;
    try std.testing.expectEqualStrings("grpc", built.cfg.groups[built.cfg.routes[grpc_id].backends[0].group_index].name);
    try std.testing.expectEqualStrings("http", built.cfg.groups[built.cfg.routes[fallback_id].backends[0].group_index].name);
}
