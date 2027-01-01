const std = @import("std");
const translate = @import("seimbang").kube_translate;

test "HTTPRoute compiles ready EndpointSlice and Gateway listener" {
    const input =
        \\{"control_socket":"/run/seimbang/control.sock","admin_address":"127.0.0.1:9901","gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"web","port":8080,"protocol":"HTTP","hostname":"app.example.test","allowedRoutes":{"namespaces":{"from":"All"}}}]}}],
        \\"http_routes":[{"metadata":{"namespace":"apps","name":"app"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"web"}],"hostnames":["app.example.test"],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/api"},"headers":[{"name":"x-tier","value":"gold"}]}],"backendRefs":[{"name":"api","port":8080,"weight":3}]}]}}],
        \\"services":[{"metadata":{"namespace":"apps","name":"api"},"spec":{"ports":[{"name":"http","port":8080,"targetPort":9000,"protocol":"TCP"},{"name":"metrics","port":9090,"targetPort":9100,"protocol":"TCP"}]}}],
        \\"endpoint_slices":[{"metadata":{"namespace":"apps","labels":{"kubernetes.io/service-name":"api"}},"ports":[{"name":"metrics","port":9100},{"name":"http","port":9000}],"endpoints":[{"addresses":["10.0.0.12"],"conditions":{"ready":true}},{"addresses":["10.0.0.13"],"conditions":{"ready":false}},{"addresses":["10.0.0.14"],"conditions":{"ready":true,"terminating":true}}]}]
        \\}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var config = try @import("seimbang").config.parse(std.testing.allocator, output);
    defer config.deinit();
    try std.testing.expectEqual(@as(usize, 1), config.listeners.len);
    try std.testing.expectEqualStrings("app.example.test", config.routes[0].host);
    try std.testing.expectEqualStrings("/api", config.routes[0].path_prefix);
    try std.testing.expectEqualStrings("x-tier", config.routes[0].header_matches[0].name);
    try std.testing.expectEqualStrings("gold", config.routes[0].header_matches[0].value);
    try std.testing.expectEqual(@as(u32, 3), config.routes[0].backends[0].weight);
    try std.testing.expectEqual(@as(usize, 1), config.groups[0].endpoints.len);
    try std.testing.expectEqualStrings("10.0.0.12", config.groups[0].endpoints[0].host);
    try std.testing.expectEqual(@as(u16, 9000), config.groups[0].endpoints[0].port);
    try std.testing.expect(config.control != null);
    try std.testing.expectEqualStrings("/run/seimbang/control.sock", config.control.?.socket);
    try std.testing.expect(config.admin != null);
    try std.testing.expectEqual(@as(u16, 9901), config.admin.?.port);
}

test "identical routes on separate Gateways sharing one listener deduplicate" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"gateway-add-listener"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP","allowedRoutes":{"namespaces":{"from":"All"}}}]}},
        \\{"metadata":{"namespace":"edge","name":"gateway-remove-listener"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP","allowedRoutes":{"namespaces":{"from":"All"}}}]}}],
        \\"http_routes":[
        \\{"metadata":{"namespace":"apps","name":"route-add"},"spec":{"parentRefs":[{"namespace":"edge","name":"gateway-add-listener","sectionName":"http"}],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}],"backendRefs":[{"name":"api","port":8080}]}]}},
        \\{"metadata":{"namespace":"apps","name":"route-remove"},"spec":{"parentRefs":[{"namespace":"edge","name":"gateway-remove-listener","sectionName":"http"}],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}],"backendRefs":[{"name":"api","port":8080}]}]}}],
        \\"grpc_routes":[],"services":[{"metadata":{"namespace":"apps","name":"api"},"spec":{"ports":[{"port":8080,"targetPort":9000}]}}],
        \\"endpoint_slices":[{"metadata":{"namespace":"apps","labels":{"kubernetes.io/service-name":"api"}},"ports":[{"port":9000}],"endpoints":[{"addresses":["10.0.0.12"],"conditions":{"ready":true}}]}],
        \\"reference_grants":[],"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 1), cfg.routes.len);
    try std.testing.expectEqual(@as(usize, 1), cfg.groups.len);
}

test "equal Gateway API matches keep oldest precedence and report the shadowed route" {
    const older =
        \\{"metadata":{"namespace":"apps","name":"older","creationTimestamp":"2026-12-08T09:00:00Z"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"http"}],"rules":[{"backendRefs":[{"name":"api-v1","port":8080}]}]}}
    ;
    const newer =
        \\{"metadata":{"namespace":"apps","name":"newer","creationTimestamp":"2026-12-08T10:00:00Z"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"http"}],"rules":[{"backendRefs":[{"name":"api-v2","port":8080}]}]}}
    ;
    const orders = [_][2][]const u8{ .{ newer, older }, .{ older, newer } };
    for (orders) |order| {
        const input = try std.fmt.allocPrint(std.testing.allocator,
            \\{{"gateway_class":{{"metadata":{{"name":"seimbang"}},"spec":{{"controllerName":"seimbang.io/gateway-controller"}}}},
            \\"gateways":[{{"metadata":{{"namespace":"edge","name":"public"}},"spec":{{"gatewayClassName":"seimbang","listeners":[{{"name":"http","port":80,"protocol":"HTTP","allowedRoutes":{{"namespaces":{{"from":"All"}}}}}}]}}}}],
            \\"http_routes":[{s},{s}],
            \\"grpc_routes":[],"services":[{{"metadata":{{"namespace":"apps","name":"api-v1"}},"spec":{{"ports":[{{"port":8080,"targetPort":9001}}]}}}},{{"metadata":{{"namespace":"apps","name":"api-v2"}},"spec":{{"ports":[{{"port":8080,"targetPort":9002}}]}}}}],
            \\"endpoint_slices":[{{"metadata":{{"namespace":"apps","labels":{{"kubernetes.io/service-name":"api-v1"}}}},"ports":[{{"port":9001}}],"endpoints":[{{"addresses":["10.0.0.11"],"conditions":{{"ready":true}}}}]}},{{"metadata":{{"namespace":"apps","labels":{{"kubernetes.io/service-name":"api-v2"}}}},"ports":[{{"port":9002}}],"endpoints":[{{"addresses":["10.0.0.12"],"conditions":{{"ready":true}}}}]}}],
            \\"reference_grants":[],"fallback_listeners":[{{"name":"public-http","address":"0.0.0.0:8080"}}]}}
        , .{ order[0], order[1] });
        defer std.testing.allocator.free(input);
        const output = try translate.compile(std.testing.allocator, input);
        defer std.testing.allocator.free(output);
        const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, output, .{});
        defer parsed.deinit();
        const conflicts = parsed.value.object.get("conflicts").?.array.items;
        try std.testing.expectEqual(@as(usize, 1), conflicts.len);
        try std.testing.expectEqualStrings("newer", conflicts[0].object.get("name").?.string);
        try std.testing.expectEqualStrings("older", conflicts[0].object.get("winner_name").?.string);
        var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
        defer cfg.deinit();
        try std.testing.expectEqual(@as(usize, 1), cfg.routes.len);
        try std.testing.expectEqualStrings("apps_api-v1_8080", cfg.routes[0].backends[0].group);
    }
}

test "generic GRPCRoute stays distinct from HTTP catchall" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"web","port":8080,"protocol":"HTTP","allowedRoutes":{"namespaces":{"from":"All"},"kinds":[{"kind":"HTTPRoute"},{"kind":"GRPCRoute"}]}}]}}],
        \\"http_routes":[{"metadata":{"namespace":"apps","name":"http"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"web"}],"rules":[{"backendRefs":[{"name":"api","port":8080}]}]}}],
        \\"grpc_routes":[{"metadata":{"namespace":"apps","name":"grpc"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"web"}],"rules":[{"backendRefs":[{"name":"api","port":8080}]}]}}],
        \\"services":[{"metadata":{"namespace":"apps","name":"api"},"spec":{"ports":[{"port":8080,"targetPort":9000}]}}],
        \\"endpoint_slices":[{"metadata":{"namespace":"apps","labels":{"kubernetes.io/service-name":"api"}},"ports":[{"port":9000}],"endpoints":[{"addresses":["10.0.0.12"],"conditions":{"ready":true}}]}],
        \\"reference_grants":[],"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 2), cfg.routes.len);
    try std.testing.expect(!cfg.routes[0].grpc_route);
    try std.testing.expect(cfg.routes[1].grpc_route);
    try std.testing.expect(cfg.listeners[0].h2c);
}

test "HTTPRoute exact path match does not emit a path prefix" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP","allowedRoutes":{"namespaces":{"from":"All"}}}]}}],
        \\"http_routes":[{"metadata":{"namespace":"apps","name":"app"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"http"}],"rules":[{"matches":[{"path":{"type":"Exact","value":"/exact"}}],"backendRefs":[{"name":"api","port":8080}]}]}}],
        \\"grpc_routes":[],"services":[{"metadata":{"namespace":"apps","name":"api"},"spec":{"ports":[{"port":8080,"targetPort":9000}]}}],
        \\"endpoint_slices":[{"metadata":{"namespace":"apps","labels":{"kubernetes.io/service-name":"api"}},"ports":[{"port":9000}],"endpoints":[{"addresses":["10.0.0.12"],"conditions":{"ready":true}}]}],
        \\"reference_grants":[],"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 1), cfg.routes.len);
    try std.testing.expectEqualStrings("/exact", cfg.routes[0].path_exact.?);
}

test "HTTPRoute request and response header modifiers reach proxy config" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP","allowedRoutes":{"namespaces":{"from":"All"}}}]}}],
        \\"http_routes":[{"metadata":{"namespace":"apps","name":"app"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"http"}],"hostnames":["app.example.test"],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}],"filters":[{"type":"RequestHeaderModifier","requestHeaderModifier":{"set":[{"name":"X-Set","value":"fixed"}],"add":[{"name":"X-Add","value":"extra"}],"remove":["X-Remove"]}},{"type":"ResponseHeaderModifier","responseHeaderModifier":{"set":[{"name":"X-Reply","value":"gateway"}]}}],"backendRefs":[{"name":"api","port":8080}]}]}}],
        \\"grpc_routes":[],"services":[{"metadata":{"namespace":"apps","name":"api"},"spec":{"ports":[{"port":8080,"targetPort":9000}]}}],
        \\"endpoint_slices":[{"metadata":{"namespace":"apps","labels":{"kubernetes.io/service-name":"api"}},"ports":[{"port":9000}],"endpoints":[{"addresses":["10.0.0.12"],"conditions":{"ready":true}}]}],
        \\"reference_grants":[],"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer cfg.deinit();
    const request = cfg.routes[0].request_header_modifier.?;
    const response = cfg.routes[0].response_header_modifier.?;
    try std.testing.expectEqualStrings("X-Add", request.add[0].name);
    try std.testing.expectEqualStrings("extra", request.add[0].value);
    try std.testing.expectEqualStrings("X-Set", request.set[0].name);
    try std.testing.expectEqualStrings("X-Remove", request.remove[0]);
    try std.testing.expectEqualStrings("X-Reply", response.set[0].name);
}

test "cross namespace Service reference needs ReferenceGrant" {
    const base =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"web","port":8080,"protocol":"HTTP","allowedRoutes":{"namespaces":{"from":"All"}}}]}}],
        \\"http_routes":[{"metadata":{"namespace":"apps","name":"app"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"web"}],"rules":[{"backendRefs":[{"name":"api","namespace":"data","port":8080}]}]}}],
        \\"services":[{"metadata":{"namespace":"data","name":"api"},"spec":{"ports":[{"port":8080} ]}}],
        \\"endpoint_slices":[{"metadata":{"namespace":"data","labels":{"kubernetes.io/service-name":"api"}},"ports":[{"port":8080}],"endpoints":[{"addresses":["10.0.0.12"]}]}],
        \\"reference_grants":[]}
    ;
    const output = try translate.compile(std.testing.allocator, base);
    defer std.testing.allocator.free(output);
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 1), cfg.routes.len);
    try std.testing.expectEqual(@as(usize, 0), cfg.routes[0].backends.len);
    var standalone = try @import("seimbang").config.parseWithDiag(std.testing.allocator, output);
    defer standalone.deinit();

    const granted = try std.mem.replaceOwned(u8, std.testing.allocator, base, "\"reference_grants\":[]", "\"reference_grants\":[{\"metadata\":{\"namespace\":\"data\"},\"spec\":{\"from\":[{\"group\":\"gateway.networking.k8s.io\",\"kind\":\"HTTPRoute\",\"namespace\":\"apps\"}],\"to\":[{\"group\":\"\",\"kind\":\"Service\",\"name\":\"api\"}]}}]");
    defer std.testing.allocator.free(granted);
    const permitted_output = try translate.compile(std.testing.allocator, granted);
    defer std.testing.allocator.free(permitted_output);
    var permitted = try @import("seimbang").config.parseManaged(std.testing.allocator, permitted_output);
    defer permitted.deinit();
    try std.testing.expectEqual(@as(usize, 1), permitted.routes.len);
}

test "HTTPS Gateway listener compiles TLS Secret into in-memory certificate binding" {
    const input =
        \\{"control_socket":"/run/seimbang/control.sock","admin_address":"127.0.0.1:9901",
        \\"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"secure","port":8443,"protocol":"HTTPS","hostname":"app.example.test","allowedRoutes":{"namespaces":{"from":"All"}},"tls":{"certificateRefs":[{"name":"web-cert"}]}}]}}],
        \\"http_routes":[],"grpc_routes":[{"metadata":{"namespace":"apps","name":"rpc"},"spec":{"parentRefs":[{"namespace":"edge","name":"public","sectionName":"secure"}],"hostnames":["app.example.test"],"rules":[{"matches":[{"method":{"service":"echo.v1.Echo","method":"Say"},"headers":[{"name":"x-user","value":"alice"}]}],"backendRefs":[{"name":"rpc","port":9000}]}]}}],
        \\"services":[{"metadata":{"namespace":"apps","name":"rpc"},"spec":{"ports":[{"port":9000,"targetPort":9001}]}}],
        \\"endpoint_slices":[{"metadata":{"namespace":"apps","labels":{"kubernetes.io/service-name":"rpc"}},"ports":[{"port":9001}],"endpoints":[{"addresses":["10.0.0.20"],"conditions":{"ready":true}}]}],"reference_grants":[],
        \\"secrets":[{"metadata":{"namespace":"edge","name":"web-cert"},"type":"kubernetes.io/tls","data":{"tls.crt":"LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCkNFUlQKLS0tLS1FTkQgQ0VSVElGSUNBVEUtLS0tLQo=","tls.key":"LS0tLS1CRUdJTiBQUklWQVRFIEtFWS0tLS0tCktFWQotLS0tLUVORCBQUklWQVRFIEtFWS0tLS0tCg=="}}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var config = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer config.deinit();
    try std.testing.expectEqual(@as(usize, 1), config.listeners.len);
    try std.testing.expectEqual(@as(u16, 8443), config.listeners[0].port);
    try std.testing.expectEqual(@as(usize, 1), config.listeners[0].certificates.len);
    try std.testing.expectEqualStrings("app.example.test", config.listeners[0].certificates[0].host.?);
    try std.testing.expect(!config.listeners[0].certificates[0].verify_hostname);
    try std.testing.expect(!config.listeners[0].h2c);
    try std.testing.expect(std.mem.startsWith(u8, config.listeners[0].certificates[0].cert_pem.?, "-----BEGIN CERTIFICATE-----"));
    try std.testing.expect(std.mem.startsWith(u8, config.listeners[0].certificates[0].key_pem.?, "-----BEGIN PRIVATE KEY-----"));
    try std.testing.expectEqualStrings("echo.v1.Echo", config.routes[0].grpc_service.?);
    try std.testing.expect(config.routes[0].grpc_route);
    try std.testing.expectEqualStrings("Say", config.routes[0].grpc_method.?);
    try std.testing.expectEqualStrings("x-user", config.routes[0].header_matches[0].name);
    try std.testing.expectEqual(@import("seimbang").config.Protocol.h2c, config.groups[0].protocol);
}

test "managed config accepts wildcard TLS certificate host" {
    const input =
        \\{"schema_version":1,"listeners":[{"name":"secure","address":"127.0.0.1:8443","tls":true,"certificates":[
        \\{"cert_pem":"CERT","key_pem":"KEY"},{"host":"*.example.test","cert_pem":"CERT2","key_pem":"KEY2"}]}],
        \\"routes":[],"backend_groups":[]}
    ;
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, input);
    defer cfg.deinit();
    try std.testing.expectEqualStrings("*.example.test", cfg.listeners[0].certificates[1].host.?);
    try std.testing.expect(cfg.listeners[0].certificates[1].verify_hostname);
}

test "hostless HTTPS Gateway listeners keep one default certificate binding" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[
        \\{"metadata":{"namespace":"apps","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"https","port":443,"protocol":"HTTPS","tls":{"certificateRefs":[{"name":"app-cert"}]}}]}},
        \\{"metadata":{"namespace":"seimbang-system","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"https","port":443,"protocol":"HTTPS","tls":{"certificateRefs":[{"name":"default-cert"}]}}]}}],
        \\"http_routes":[{"metadata":{"namespace":"apps","name":"app"},"spec":{"parentRefs":[{"name":"public","sectionName":"https"}],"hostnames":["app.example.test"],"rules":[]}}],
        \\"grpc_routes":[],"services":[],"endpoint_slices":[],"reference_grants":[],
        \\"secrets":[
        \\{"metadata":{"namespace":"seimbang-system","name":"default-cert"},"type":"kubernetes.io/tls","data":{"tls.crt":"LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCkNFUlQKLS0tLS1FTkQgQ0VSVElGSUNBVEUtLS0tLQo=","tls.key":"LS0tLS1CRUdJTiBQUklWQVRFIEtFWS0tLS0tCktFWQotLS0tLUVORCBQUklWQVRFIEtFWS0tLS0tCg=="}},
        \\{"metadata":{"namespace":"apps","name":"app-cert"},"type":"kubernetes.io/tls","data":{"tls.crt":"LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCkNFUlQKLS0tLS1FTkQgQ0VSVElGSUNBVEUtLS0tLQo=","tls.key":"LS0tLS1CRUdJTiBQUklWQVRFIEtFWS0tLS0tCktFWQotLS0tLUVORCBQUklWQVRFIEtFWS0tLS0tCg=="}}],
        \\"fallback_listeners":[{"name":"public-https","address":"0.0.0.0:8443","tls":true}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 1), cfg.listeners.len);
    try std.testing.expectEqual(@as(usize, 1), cfg.listeners[0].certificates.len);
    try std.testing.expect(cfg.listeners[0].certificates[0].host == null);
}

test "route status distinguishes listener hostname mismatch" {
    const input =
        \\{"route":{"metadata":{"namespace":"apps"},"spec":{"hostnames":["wrong.other.test"],"parentRefs":[{"name":"public","namespace":"edge","sectionName":"web"}],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}]}]}},
        \\"parent":{"name":"public","namespace":"edge","sectionName":"web"},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"web","protocol":"HTTP","port":80,"hostname":"*.example.test","allowedRoutes":{"namespaces":{"from":"All"}}}]}}]}
    ;
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, input, .{});
    defer parsed.deinit();
    const root = parsed.value;
    const assessment = translate.assessParent(
        root.object.get("route").?,
        root.object.get("parent").?,
        "seimbang",
        root.object.get("gateways").?.array.items,
        &.{},
        &.{},
        &.{},
        "HTTPRoute",
    );
    try std.testing.expect(!assessment.accepted);
    try std.testing.expectEqualStrings("NoMatchingListenerHostname", assessment.accepted_reason);
}

test "route status rejects cross-namespace parent refs by listener policy" {
    const input =
        \\{"route":{"metadata":{"namespace":"apps"},"spec":{"parentRefs":[{"name":"public","namespace":"edge"}],"hostnames":["api.example.test"],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}]}]}},
        \\"parent":{"name":"public","namespace":"edge"},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"web","protocol":"HTTP","port":80,"allowedRoutes":{"namespaces":{"from":"Same"}}}]}}]}
    ;
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, input, .{});
    defer parsed.deinit();
    const root = parsed.value;
    const assessment = translate.assessParent(
        root.object.get("route").?,
        root.object.get("parent").?,
        "seimbang",
        root.object.get("gateways").?.array.items,
        &.{},
        &.{},
        &.{},
        "HTTPRoute",
    );
    try std.testing.expect(!assessment.accepted);
    try std.testing.expectEqualStrings("NotAllowedByListeners", assessment.accepted_reason);
}

test "HTTPS Gateway with absent Secret is excluded from listener snapshot" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"secure","port":8443,"protocol":"HTTPS","tls":{"certificateRefs":[{"name":"missing"}]}}]}}],
        \\"http_routes":[],"grpc_routes":[],"services":[],"endpoint_slices":[],"reference_grants":[],"secrets":[]}
    ;
    try std.testing.expectError(error.NoSupportedGatewayListener, translate.compile(std.testing.allocator, input));
}

test "Gateway listeners on standard ports share unprivileged proxy binds and SNI certificates" {
    const input =
        \\{"control_socket":"/run/seimbang/proxy.sock","admin_address":"127.0.0.1:9901",
        \\"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"edge","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[
        \\{"name":"http-a","port":80,"protocol":"HTTP","hostname":"a.example.test","allowedRoutes":{"namespaces":{"from":"All"}}},
        \\{"name":"http-b","port":80,"protocol":"HTTP","hostname":"b.example.test","allowedRoutes":{"namespaces":{"from":"All"}}},
        \\{"name":"https-a","port":443,"protocol":"HTTPS","hostname":"a.example.test","tls":{"certificateRefs":[{"name":"cert-a"}]}},
        \\{"name":"https-b","port":443,"protocol":"HTTPS","hostname":"b.example.test","tls":{"certificateRefs":[{"name":"cert-b"}]}}
        \\]}}],"http_routes":[],"grpc_routes":[],"services":[],"endpoint_slices":[],"reference_grants":[],
        \\"secrets":[{"metadata":{"namespace":"edge","name":"cert-a"},"type":"kubernetes.io/tls","data":{"tls.crt":"LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCkNFUlQKLS0tLS1FTkQgQ0VSVElGSUNBVEUtLS0tLQo=","tls.key":"LS0tLS1CRUdJTiBQUklWQVRFIEtFWS0tLS0tCktFWQotLS0tLUVORCBQUklWQVRFIEtFWS0tLS0tCg=="}},{"metadata":{"namespace":"edge","name":"cert-b"},"type":"kubernetes.io/tls","data":{"tls.crt":"LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0tCkNFUlQKLS0tLS1FTkQgQ0VSVElGSUNBVEUtLS0tLQo=","tls.key":"LS0tLS1CRUdJTiBQUklWQVRFIEtFWS0tLS0tCktFWQotLS0tLUVORCBQUklWQVRFIEtFWS0tLS0tCg=="}}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var config = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer config.deinit();
    try std.testing.expectEqual(@as(usize, 2), config.listeners.len);
    var http_index: ?usize = null;
    var https_index: ?usize = null;
    for (config.listeners, 0..) |listener, index| {
        if (listener.tls) https_index = index else http_index = index;
    }
    try std.testing.expectEqual(@as(u16, 8080), config.listeners[http_index.?].port);
    try std.testing.expectEqual(@as(u16, 8443), config.listeners[https_index.?].port);
    try std.testing.expectEqual(@as(usize, 2), config.listeners[https_index.?].certificates.len);
    try std.testing.expectEqualStrings("a.example.test", config.listeners[https_index.?].certificates[0].host.?);
    try std.testing.expectEqualStrings("b.example.test", config.listeners[https_index.?].certificates[1].host.?);
}

test "Gateway listener reuses existing managed bind and listener identity" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[{"metadata":{"namespace":"apps","name":"public"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP"}]}}],
        \\"http_routes":[],"grpc_routes":[],"services":[],"endpoint_slices":[],"reference_grants":[],"secrets":[],
        \\"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var cfg = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 1), cfg.listeners.len);
    try std.testing.expectEqualStrings("public-http", cfg.listeners[0].name);
    try std.testing.expectEqualStrings("0.0.0.0", cfg.listeners[0].host);
    try std.testing.expectEqual(@as(u16, 8080), cfg.listeners[0].port);
}

test "removing final Gateway withdraws routes but preserves bound listener modes" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[],"http_routes":[],"grpc_routes":[],"services":[],"endpoint_slices":[],"namespaces":[],"reference_grants":[],"secrets":[],
        \\"fallback_listeners":[{"name":"web","address":"0.0.0.0:8080"},{"name":"secure","address":"0.0.0.0:8443","tls":true}],
        \\"control_socket":"/run/seimbang/proxy.sock","admin_address":"127.0.0.1:9000"}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    var config = try @import("seimbang").config.parseManaged(std.testing.allocator, output);
    defer config.deinit();
    try std.testing.expectEqual(@as(usize, 2), config.listeners.len);
    try std.testing.expectEqual(@as(usize, 0), config.routes.len);
    try std.testing.expect(!config.listeners[0].tls);
    try std.testing.expect(config.listeners[1].tls);
}

test "malformed Gateway certificate does not block sibling routes" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateways":[
        \\{"metadata":{"namespace":"apps","name":"broken"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"https","port":443,"protocol":"HTTPS","tls":{"certificateRefs":[{"kind":"Secret","name":"broken-cert"}]}}]}},
        \\{"metadata":{"namespace":"apps","name":"healthy"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP"}]}}],
        \\"http_routes":[
        \\{"metadata":{"namespace":"apps","name":"broken-route"},"spec":{"parentRefs":[{"name":"broken"}],"hostnames":["broken.example.test"],"rules":[{"backendRefs":[]}] }},
        \\{"metadata":{"namespace":"apps","name":"healthy-route"},"spec":{"parentRefs":[{"name":"healthy"}],"hostnames":["healthy.example.test"],"rules":[{"backendRefs":[]}] }}],
        \\"services":[],"endpoint_slices":[],"reference_grants":[],"namespaces":[],
        \\"secrets":[{"metadata":{"namespace":"apps","name":"broken-cert"},"type":"kubernetes.io/tls","data":{"tls.crt":"bm90IFBFTQ==","tls.key":"YmFkIGtleQ=="}}],
        \\"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"},{"name":"public-https","address":"0.0.0.0:8443","tls":true}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, output, .{});
    defer parsed.deinit();
    const routes = parsed.value.object.get("routes").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), routes.len);
    try std.testing.expectEqualStrings("healthy.example.test", routes[0].object.get("host").?.string);
}

test "hostless routes from multiple Gateways use their allocated addresses" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateway_addresses_json":"[{\"type\":\"IPAddress\",\"value\":\"127.0.0.1\"},{\"type\":\"IPAddress\",\"value\":\"127.0.0.2\"}]",
        \\"gateways":[
        \\{"metadata":{"namespace":"apps","name":"first"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP"}]}},
        \\{"metadata":{"namespace":"apps","name":"second"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP"}]}}],
        \\"http_routes":[
        \\{"metadata":{"namespace":"apps","name":"first-route"},"spec":{"parentRefs":[{"name":"first"}],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}],"backendRefs":[]}]}},
        \\{"metadata":{"namespace":"apps","name":"second-route"},"spec":{"parentRefs":[{"name":"second"}],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}],"backendRefs":[]}]}}],
        \\"services":[],"endpoint_slices":[],"reference_grants":[],"namespaces":[],"secrets":[],
        \\"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, output, .{});
    defer parsed.deinit();
    const routes = parsed.value.object.get("routes").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), routes.len);
    try std.testing.expectEqualStrings("127.0.0.1", routes[0].object.get("host").?.string);
    try std.testing.expectEqualStrings("127.0.0.2", routes[1].object.get("host").?.string);
}

test "address pool preserves hostless route match when no Gateway conflict exists" {
    const input =
        \\{"gateway_class":{"metadata":{"name":"seimbang"},"spec":{"controllerName":"seimbang.io/gateway-controller"}},
        \\"gateway_addresses_json":"[{\"type\":\"IPAddress\",\"value\":\"127.0.0.1\"},{\"type\":\"IPAddress\",\"value\":\"127.0.0.2\"}]",
        \\"gateways":[{"metadata":{"namespace":"apps","name":"single"},"spec":{"gatewayClassName":"seimbang","listeners":[{"name":"http","port":80,"protocol":"HTTP"}]}}],
        \\"http_routes":[{"metadata":{"namespace":"apps","name":"single-route"},"spec":{"parentRefs":[{"name":"single"}],"rules":[{"matches":[{"path":{"type":"PathPrefix","value":"/"}}],"backendRefs":[]}]}}],
        \\"services":[],"endpoint_slices":[],"reference_grants":[],"namespaces":[],"secrets":[],
        \\"fallback_listeners":[{"name":"public-http","address":"0.0.0.0:8080"}]}
    ;
    const output = try translate.compile(std.testing.allocator, input);
    defer std.testing.allocator.free(output);
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, output, .{});
    defer parsed.deinit();
    const routes = parsed.value.object.get("routes").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), routes.len);
    try std.testing.expectEqualStrings("*", routes[0].object.get("host").?.string);
}
