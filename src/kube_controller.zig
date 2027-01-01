//! Reconcile Gateway API snapshots into the colocated managed proxy.
const std = @import("std");
const Io = std.Io;
const kube = @import("kube_client.zig");
const translate = @import("kube_translate.zig");
const config = @import("config.zig");
const tls = @import("tls.zig");

pub const Options = struct {
    api_server: []const u8,
    token_file: []const u8,
    ca_file: []const u8,
    gateway_class: []const u8,
    proxy_socket: []const u8,
    admin_address: []const u8,
    probe_address: []const u8 = "",
    gateway_addresses: []const u8 = "[]",
};

const ParsedValue = std.json.Parsed(std.json.Value);
const Envelope = struct {
    control_socket: []const u8,
    admin_address: []const u8,
    probe_address: []const u8 = "",
    gateway_addresses_json: []const u8 = "[]",
    gateway_class: std.json.Value,
    gateways: []const std.json.Value,
    http_routes: []const std.json.Value,
    grpc_routes: []const std.json.Value,
    services: []const std.json.Value,
    endpoint_slices: []const std.json.Value,
    namespaces: []const std.json.Value,
    fallback_listeners: []const ListenerFallback,
    reference_grants: []const std.json.Value,
    secrets: []const std.json.Value,
};
const ListenerFallback = struct { name: []const u8, address: []const u8, tls: bool = false, h2c: bool = false };
const StatusReply = struct {
    ok: bool,
    ready: bool = false,
    generation: u64 = 0,
    listeners: []const ListenerFallback = &.{},
    reason: []const u8 = "",
    @"error": []const u8 = "",
};
const RouteCondition = struct {
    type: []const u8,
    status: []const u8,
    observedGeneration: i64,
    lastTransitionTime: []const u8,
    reason: []const u8,
    message: []const u8,
};
const ParentStatus = struct {
    parentRef: std.json.Value,
    controllerName: []const u8,
    conditions: []const RouteCondition,
};
const StatusPatch = struct {
    metadata: struct { resourceVersion: []const u8 },
    status: struct { parents: []const std.json.Value },
};
const ConditionsPatch = struct {
    metadata: struct { resourceVersion: []const u8 },
    status: struct { conditions: []const RouteCondition },
};
const ConditionSpec = struct { type: []const u8, status: []const u8, reason: []const u8, message: []const u8 };
const SupportedKind = struct { group: []const u8, kind: []const u8 };
const GatewayListenerStatus = struct {
    name: []const u8,
    attachedRoutes: u32,
    supportedKinds: []const SupportedKind,
    conditions: []const RouteCondition,
};
const GatewayStatusPatch = struct {
    metadata: struct { resourceVersion: []const u8 },
    status: struct {
        addresses: ?[]const std.json.Value = null,
        conditions: []const RouteCondition,
        listeners: []const GatewayListenerStatus,
    },
};
const RouteKindAssessment = struct { kinds: []const SupportedKind, has_http: bool, has_grpc: bool, valid: bool };
const ListenerRefsAssessment = struct { ok: bool, reason: []const u8 };
const CompiledSnapshot = struct { conflicts: []const translate.Conflict = &.{} };

pub fn run(init: std.process.Init, options: Options) !void {
    const gpa = init.gpa;
    const token_raw = try std.Io.Dir.cwd().readFileAlloc(init.io, options.token_file, gpa, .limited(16 * 1024));
    errdefer {
        std.crypto.secureZero(u8, token_raw);
        gpa.free(token_raw);
    }
    const token = std.mem.trim(u8, token_raw, " \r\n\t");
    var client = try kube.Client.init(gpa, init.io, options.api_server, token, options.ca_file);
    std.crypto.secureZero(u8, token_raw);
    gpa.free(token_raw);
    defer client.deinit();
    try client.setTokenFile(options.token_file);
    var last_snapshot: ?[32]u8 = null;
    while (true) {
        const changed = reconcileOnce(gpa, init.io, &client, options, &last_snapshot) catch |err| blk: {
            std.log.warn("Kubernetes reconcile failed: {s}; retaining proxy generation", .{@errorName(err)});
            if (err == error.KubernetesResourceVersionExpired) continue;
            break :blk false;
        };
        if (!changed) try Io.sleep(init.io, Io.Duration.fromSeconds(1), .awake);
    }
}

pub fn reconcileOnce(
    gpa: std.mem.Allocator,
    io: Io,
    client: *kube.Client,
    options: Options,
    last_snapshot: *?[32]u8,
) !bool {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var parsed_lists: std.ArrayList(ParsedValue) = .empty;
    defer {
        for (parsed_lists.items) |*parsed| {
            wipeTlsKey(&parsed.value);
            parsed.deinit();
        }
        parsed_lists.deinit(arena);
    }
    var classes: std.ArrayList(std.json.Value) = .empty;
    var gateways: std.ArrayList(std.json.Value) = .empty;
    var routes: std.ArrayList(std.json.Value) = .empty;
    var grpc_routes: std.ArrayList(std.json.Value) = .empty;
    var services: std.ArrayList(std.json.Value) = .empty;
    var slices: std.ArrayList(std.json.Value) = .empty;
    var namespaces: std.ArrayList(std.json.Value) = .empty;
    var grants: std.ArrayList(std.json.Value) = .empty;
    var secrets: std.ArrayList(std.json.Value) = .empty;
    var secret_watches: std.ArrayList(WatchTarget) = .empty;
    var list_bytes: usize = 0;
    const class_rv = try listAll(arena, client, "/apis/gateway.networking.k8s.io/v1/gatewayclasses", &parsed_lists, &classes, &list_bytes);
    const gateway_rv = try listAll(arena, client, "/apis/gateway.networking.k8s.io/v1/gateways", &parsed_lists, &gateways, &list_bytes);
    const route_rv = try listAll(arena, client, "/apis/gateway.networking.k8s.io/v1/httproutes", &parsed_lists, &routes, &list_bytes);
    const grpc_route_rv = try listAll(arena, client, "/apis/gateway.networking.k8s.io/v1/grpcroutes", &parsed_lists, &grpc_routes, &list_bytes);
    const service_rv = try listAll(arena, client, "/api/v1/services", &parsed_lists, &services, &list_bytes);
    const slice_rv = try listAll(arena, client, "/apis/discovery.k8s.io/v1/endpointslices", &parsed_lists, &slices, &list_bytes);
    const namespace_rv = try listAll(arena, client, "/api/v1/namespaces", &parsed_lists, &namespaces, &list_bytes);
    const grant_rv = try listAll(arena, client, "/apis/gateway.networking.k8s.io/v1beta1/referencegrants", &parsed_lists, &grants, &list_bytes);
    try appendGatewaySecrets(arena, client, gateways.items, grants.items, &parsed_lists, &secrets, &secret_watches, &list_bytes);
    // Keep the Secret watches, even for rejected pairs. Recheck validity before
    // snapshot hashing so expiry and replacement work without a proxy restart.
    try filterGatewaySecrets(gpa, io, &secrets);
    const class = findNamedClass(classes.items, options.gateway_class) orelse return error.GatewayClassNotFound;
    const current = try controlRequest(gpa, io, options.proxy_socket, "status\n", null);
    defer gpa.free(current);
    const status = std.json.parseFromSlice(StatusReply, gpa, current, .{ .ignore_unknown_fields = true }) catch |err| {
        std.log.warn("proxy status response JSON rejected: {s}", .{@errorName(err)});
        return err;
    };
    defer status.deinit();
    if (!status.value.ok or status.value.generation == std.math.maxInt(u64)) return error.ProxyStatusUnavailable;
    const input = try std.json.Stringify.valueAlloc(arena, Envelope{
        .control_socket = options.proxy_socket,
        .admin_address = options.admin_address,
        .probe_address = options.probe_address,
        .gateway_addresses_json = options.gateway_addresses,
        .gateway_class = class,
        .gateways = gateways.items,
        .http_routes = routes.items,
        .grpc_routes = grpc_routes.items,
        .services = services.items,
        .endpoint_slices = slices.items,
        .namespaces = namespaces.items,
        .fallback_listeners = status.value.listeners,
        .reference_grants = grants.items,
        .secrets = secrets.items,
    }, .{});
    defer std.crypto.secureZero(u8, input);
    const config_bytes = translate.compile(arena, input) catch |err| {
        std.log.warn("Gateway API snapshot translation failed: {s}", .{@errorName(err)});
        return err;
    };
    defer std.crypto.secureZero(u8, config_bytes);
    if (config_bytes.len > 1 << 20) return error.ProxySnapshotTooLarge;
    const compiled = try std.json.parseFromSliceLeaky(CompiledSnapshot, arena, config_bytes, .{ .ignore_unknown_fields = true });
    for (compiled.conflicts) |conflict| {
        std.log.warn("Gateway API route conflict: {s} {s}/{s} is shadowed by older {s} {s}/{s}", .{
            conflict.route_kind, conflict.namespace, conflict.name, conflict.winner_kind, conflict.winner_namespace, conflict.winner_name,
        });
    }
    var snapshot_hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(config_bytes, &snapshot_hash, .{});
    if (last_snapshot.*) |previous| {
        if (status.value.ready and std.mem.eql(u8, &previous, &snapshot_hash)) {
            try updateRouteStatuses(arena, io, client, routes.items, "HTTPRoute", "httproutes", options.gateway_class, gateways.items, services.items, grants.items, namespaces.items, compiled.conflicts);
            try updateRouteStatuses(arena, io, client, grpc_routes.items, "GRPCRoute", "grpcroutes", options.gateway_class, gateways.items, services.items, grants.items, namespaces.items, compiled.conflicts);
            try updateGatewayClassStatuses(arena, io, client, classes.items);
            try updateGatewayStatuses(arena, io, client, gateways.items, options.gateway_class, routes.items, grpc_routes.items, services.items, grants.items, namespaces.items, secrets.items, options.gateway_addresses);
            return watchChanges(gpa, client, &.{
                .{ .path = "/apis/discovery.k8s.io/v1/endpointslices", .resource_version = slice_rv },
                .{ .path = "/api/v1/services", .resource_version = service_rv },
                .{ .path = "/apis/gateway.networking.k8s.io/v1/httproutes", .resource_version = route_rv },
                .{ .path = "/apis/gateway.networking.k8s.io/v1/grpcroutes", .resource_version = grpc_route_rv },
                .{ .path = "/apis/gateway.networking.k8s.io/v1/gateways", .resource_version = gateway_rv },
                .{ .path = "/api/v1/namespaces", .resource_version = namespace_rv },
                .{ .path = "/apis/gateway.networking.k8s.io/v1beta1/referencegrants", .resource_version = grant_rv },
                .{ .path = "/apis/gateway.networking.k8s.io/v1/gatewayclasses", .resource_version = class_rv },
            }, secret_watches.items);
        }
    }
    var candidate = config.parseManaged(gpa, config_bytes) catch |err| {
        std.log.warn("translated proxy snapshot rejected: {s}", .{@errorName(err)});
        return err;
    };
    defer candidate.deinit();
    var materials = tls.Material.prepare(gpa, io, &candidate) catch |err| {
        std.log.warn("translated TLS material rejected: {s}", .{@errorName(err)});
        return err;
    };
    defer materials.deinit();
    const generation = status.value.generation + 1;
    const header = try std.fmt.allocPrint(gpa, "apply {d} {d}\n", .{ generation, config_bytes.len });
    defer gpa.free(header);
    const reply_bytes = try controlRequest(gpa, io, options.proxy_socket, header, config_bytes);
    defer gpa.free(reply_bytes);
    const reply = std.json.parseFromSlice(StatusReply, gpa, reply_bytes, .{ .ignore_unknown_fields = true }) catch |err| {
        std.log.warn("proxy apply response JSON rejected: {s}", .{@errorName(err)});
        return err;
    };
    defer reply.deinit();
    if (!reply.value.ok or reply.value.generation != generation) {
        const reason = if (reply.value.reason.len != 0) reply.value.reason else reply.value.@"error";
        if (reason.len != 0) {
            std.log.warn("proxy rejected Gateway API generation {d}: {s}", .{ generation, reason });
        }
        return error.ProxyRejectedSnapshot;
    }
    std.log.info("applied Gateway API generation {d} ({d} routes)", .{ generation, candidate.routes.len });
    last_snapshot.* = snapshot_hash;
    try updateRouteStatuses(arena, io, client, routes.items, "HTTPRoute", "httproutes", options.gateway_class, gateways.items, services.items, grants.items, namespaces.items, compiled.conflicts);
    try updateRouteStatuses(arena, io, client, grpc_routes.items, "GRPCRoute", "grpcroutes", options.gateway_class, gateways.items, services.items, grants.items, namespaces.items, compiled.conflicts);
    try updateGatewayClassStatuses(arena, io, client, classes.items);
    try updateGatewayStatuses(arena, io, client, gateways.items, options.gateway_class, routes.items, grpc_routes.items, services.items, grants.items, namespaces.items, secrets.items, options.gateway_addresses);
    return watchChanges(gpa, client, &.{
        .{ .path = "/apis/discovery.k8s.io/v1/endpointslices", .resource_version = slice_rv },
        .{ .path = "/api/v1/services", .resource_version = service_rv },
        .{ .path = "/apis/gateway.networking.k8s.io/v1/httproutes", .resource_version = route_rv },
        .{ .path = "/apis/gateway.networking.k8s.io/v1/grpcroutes", .resource_version = grpc_route_rv },
        .{ .path = "/apis/gateway.networking.k8s.io/v1/gateways", .resource_version = gateway_rv },
        .{ .path = "/api/v1/namespaces", .resource_version = namespace_rv },
        .{ .path = "/apis/gateway.networking.k8s.io/v1beta1/referencegrants", .resource_version = grant_rv },
        .{ .path = "/apis/gateway.networking.k8s.io/v1/gatewayclasses", .resource_version = class_rv },
    }, secret_watches.items);
}

fn listAll(
    allocator: std.mem.Allocator,
    client: *kube.Client,
    base_path: []const u8,
    documents: *std.ArrayList(ParsedValue),
    output: *std.ArrayList(std.json.Value),
    total_bytes: *usize,
) ![]const u8 {
    var continuation: []const u8 = "";
    var resource_version: []const u8 = "";
    while (true) {
        const path = if (continuation.len == 0) blk: {
            break :blk try std.fmt.allocPrint(allocator, "{s}?limit=500", .{base_path});
        } else blk: {
            const encoded = try percentEncode(allocator, continuation);
            defer allocator.free(encoded);
            break :blk try std.fmt.allocPrint(allocator, "{s}?limit=500&continue={s}", .{ base_path, encoded });
        };
        defer allocator.free(path);
        const body = try client.get(path);
        defer client.allocator.free(body);
        total_bytes.* = try std.math.add(usize, total_bytes.*, body.len);
        if (total_bytes.* > 8 << 20) return error.KubernetesSnapshotTooLarge;
        const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch |err| {
            std.log.warn("Kubernetes list {s} JSON rejected: {s}", .{ base_path, @errorName(err) });
            return err;
        };
        try documents.append(allocator, parsed);
        const root = documents.items[documents.items.len - 1].value;
        if (root != .object) return error.InvalidKubernetesList;
        const items = root.object.get("items") orelse return error.InvalidKubernetesList;
        if (items != .array) return error.InvalidKubernetesList;
        try output.appendSlice(allocator, items.array.items);
        if (output.items.len > 10_000) return error.KubernetesResourceLimitExceeded;
        const metadata = root.object.get("metadata") orelse .null;
        if (metadata == .object) {
            const rv = metadata.object.get("resourceVersion") orelse .null;
            if (rv == .string) resource_version = rv.string;
        }
        continuation = if (metadata == .object) blk: {
            const value = metadata.object.get("continue") orelse break :blk "";
            break :blk if (value == .string) value.string else "";
        } else "";
        if (continuation.len == 0) break;
        if (documents.items.len >= 100) return error.KubernetesListPageLimitExceeded;
    }
    if (resource_version.len == 0) return error.KubernetesResourceVersionMissing;
    return resource_version;
}

fn appendGatewaySecrets(
    allocator: std.mem.Allocator,
    client: *kube.Client,
    gateways: []const std.json.Value,
    grants: []const std.json.Value,
    documents: *std.ArrayList(ParsedValue),
    secrets: *std.ArrayList(std.json.Value),
    secret_watches: *std.ArrayList(WatchTarget),
    total_bytes: *usize,
) !void {
    for (gateways) |gateway| {
        const metadata = objectField(gateway, "metadata") orelse continue;
        const gateway_ns = stringField(metadata, "namespace", "default");
        const spec = objectField(gateway, "spec") orelse continue;
        for (arrayField(spec, "listeners")) |listener| {
            if (!std.mem.eql(u8, stringField(listener, "protocol", ""), "HTTPS")) continue;
            const tls_config = objectField(listener, "tls") orelse continue;
            for (arrayField(tls_config, "certificateRefs")) |reference| {
                const name = stringField(reference, "name", "");
                const namespace = stringField(reference, "namespace", gateway_ns);
                if (name.len == 0 or
                    !std.mem.eql(u8, stringField(reference, "kind", "Secret"), "Secret") or
                    !std.mem.eql(u8, stringField(reference, "group", ""), "")) continue;
                if (!std.mem.eql(u8, namespace, gateway_ns) and !controllerReferenceAllowed(
                    grants,
                    "gateway.networking.k8s.io",
                    "Gateway",
                    gateway_ns,
                    "",
                    "Secret",
                    namespace,
                    name,
                )) continue;
                if (secretAlreadyLoaded(secrets.items, namespace, name)) continue;
                const encoded_namespace = try percentEncode(allocator, namespace);
                defer allocator.free(encoded_namespace);
                const encoded_name = try percentEncode(allocator, name);
                defer allocator.free(encoded_name);
                const path = try std.fmt.allocPrint(allocator, "/api/v1/namespaces/{s}/secrets/{s}", .{ encoded_namespace, encoded_name });
                defer allocator.free(path);
                const body = client.get(path) catch |err| switch (err) {
                    error.KubernetesResourceNotFound => {
                        if (!watchAlreadyAdded(secret_watches.items, path)) try secret_watches.append(allocator, .{ .path = try allocator.dupe(u8, path), .resource_version = "0" });
                        continue;
                    },
                    else => return err,
                };
                defer client.allocator.free(body);
                defer std.crypto.secureZero(u8, body);
                total_bytes.* = try std.math.add(usize, total_bytes.*, body.len);
                if (total_bytes.* > 8 << 20) return error.KubernetesSnapshotTooLarge;
                const parsed = std.json.parseFromSlice(std.json.Value, allocator, body, .{}) catch |err| {
                    std.log.warn("Kubernetes Secret {s}/{s} JSON rejected: {s}", .{ namespace, name, @errorName(err) });
                    return err;
                };
                documents.append(allocator, parsed) catch |err| {
                    parsed.deinit();
                    return err;
                };
                try secrets.append(allocator, parsed.value);
                const secret_metadata = objectField(parsed.value, "metadata") orelse return error.InvalidKubernetesSecret;
                const resource_version = stringField(secret_metadata, "resourceVersion", "");
                if (resource_version.len == 0) return error.KubernetesResourceVersionMissing;
                if (!watchAlreadyAdded(secret_watches.items, path)) try secret_watches.append(allocator, .{ .path = try allocator.dupe(u8, path), .resource_version = resource_version });
            }
        }
    }
}

fn controllerReferenceAllowed(
    grants: []const std.json.Value,
    source_group: []const u8,
    source_kind: []const u8,
    source_ns: []const u8,
    target_group: []const u8,
    target_kind: []const u8,
    target_ns: []const u8,
    target_name: []const u8,
) bool {
    for (grants) |grant| {
        const metadata = objectField(grant, "metadata") orelse continue;
        if (!std.mem.eql(u8, stringField(metadata, "namespace", ""), target_ns)) continue;
        const spec = objectField(grant, "spec") orelse continue;
        var from_matches = false;
        for (arrayField(spec, "from")) |from| {
            if (std.mem.eql(u8, stringField(from, "group", ""), source_group) and
                std.mem.eql(u8, stringField(from, "kind", ""), source_kind) and
                std.mem.eql(u8, stringField(from, "namespace", ""), source_ns)) from_matches = true;
        }
        if (!from_matches) continue;
        for (arrayField(spec, "to")) |to| {
            if (!std.mem.eql(u8, stringField(to, "group", ""), target_group) or
                !std.mem.eql(u8, stringField(to, "kind", ""), target_kind)) continue;
            const allowed_name = stringField(to, "name", "");
            if (allowed_name.len == 0 or std.mem.eql(u8, allowed_name, target_name)) return true;
        }
    }
    return false;
}

fn filterGatewaySecrets(allocator: std.mem.Allocator, io: std.Io, secrets: *std.ArrayList(std.json.Value)) !void {
    var count: usize = 0;
    for (secrets.items) |secret| {
        if (!std.mem.eql(u8, stringField(secret, "type", ""), "kubernetes.io/tls")) continue;
        const data = objectField(secret, "data") orelse continue;
        validateSecretPair(allocator, io, data) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => {
                const meta = objectField(secret, "metadata") orelse .null;
                std.log.warn("Skipping TLS Secret {s}/{s}: {s}", .{
                    stringField(meta, "namespace", "default"), stringField(meta, "name", ""), @errorName(err),
                });
                continue;
            },
        };
        secrets.items[count] = secret;
        count += 1;
    }
    secrets.shrinkRetainingCapacity(count);
}

fn validateSecretPair(allocator: std.mem.Allocator, io: std.Io, data: std.json.Value) !void {
    const cert = try translate.decodeBase64(allocator, stringField(data, "tls.crt", ""));
    defer allocator.free(cert);
    const key = try translate.decodeBase64(allocator, stringField(data, "tls.key", ""));
    defer {
        std.crypto.secureZero(u8, key);
        allocator.free(key);
    }
    try tls.validatePemPair(allocator, io, cert, key);
}

fn secretAlreadyLoaded(secrets: []const std.json.Value, namespace: []const u8, name: []const u8) bool {
    for (secrets) |secret| {
        const metadata = objectField(secret, "metadata") orelse continue;
        if (std.mem.eql(u8, stringField(metadata, "namespace", "default"), namespace) and
            std.mem.eql(u8, stringField(metadata, "name", ""), name)) return true;
    }
    return false;
}

fn wipeTlsKey(value: *std.json.Value) void {
    if (value.* != .object) return;
    if (value.object.getPtr("data")) |data| {
        if (data.* == .object) {
            if (data.object.get("tls.key")) |key| {
                if (key == .string) std.crypto.secureZero(u8, @constCast(key.string));
            }
        }
    }
}

fn objectField(value: std.json.Value, name: []const u8) ?std.json.Value {
    if (value != .object) return null;
    return value.object.get(name);
}

fn arrayField(value: std.json.Value, name: []const u8) []const std.json.Value {
    const found = objectField(value, name) orelse return &.{};
    return if (found == .array) found.array.items else &.{};
}

fn stringField(value: std.json.Value, name: []const u8, fallback: []const u8) []const u8 {
    const found = objectField(value, name) orelse return fallback;
    return if (found == .string) found.string else fallback;
}

const WatchTarget = struct { path: []const u8, resource_version: []const u8 };
const WatchState = struct { changed: bool = false };

fn watchChanges(allocator: std.mem.Allocator, client: *kube.Client, targets: []const WatchTarget, secret_targets: []const WatchTarget) !bool {
    var state: WatchState = .{};
    for (targets) |target| {
        const encoded = try percentEncode(allocator, target.resource_version);
        defer allocator.free(encoded);
        const path = try std.fmt.allocPrint(allocator, "{s}?watch=true&allowWatchBookmarks=true&timeoutSeconds=1&resourceVersion={s}", .{ target.path, encoded });
        defer allocator.free(path);
        client.watch(path, &state, onWatchEvent) catch |err| switch (err) {
            error.KubernetesResourceVersionExpired => return err,
            else => return err,
        };
        if (state.changed) return true;
    }
    for (secret_targets) |target| {
        const encoded = try percentEncode(allocator, target.resource_version);
        defer allocator.free(encoded);
        const path = try std.fmt.allocPrint(allocator, "{s}?watch=true&allowWatchBookmarks=true&timeoutSeconds=1&resourceVersion={s}", .{ target.path, encoded });
        defer allocator.free(path);
        try client.watch(path, &state, onWatchEvent);
        if (state.changed) return true;
    }
    return false;
}

fn watchAlreadyAdded(targets: []const WatchTarget, path: []const u8) bool {
    for (targets) |target| if (std.mem.eql(u8, target.path, path)) return true;
    return false;
}

fn onWatchEvent(context: *anyopaque, event: std.json.Value) anyerror!void {
    const state: *WatchState = @ptrCast(@alignCast(context));
    if (event != .object) return error.InvalidKubernetesWatchEvent;
    const kind = event.object.get("type") orelse return error.InvalidKubernetesWatchEvent;
    if (kind != .string) return error.InvalidKubernetesWatchEvent;
    if (std.mem.eql(u8, kind.string, "ERROR")) {
        const object = event.object.get("object") orelse .null;
        if (object == .object) {
            const code = object.object.get("code") orelse .null;
            if (code == .integer and code.integer == 410) return error.KubernetesResourceVersionExpired;
        }
        return error.KubernetesWatchRejected;
    }
    if (std.mem.eql(u8, kind.string, "ADDED") or std.mem.eql(u8, kind.string, "MODIFIED") or std.mem.eql(u8, kind.string, "DELETED")) state.changed = true;
}

fn percentEncode(allocator: std.mem.Allocator, text: []const u8) ![]u8 {
    var output: std.ArrayList(u8) = .empty;
    errdefer output.deinit(allocator);
    const hex = "0123456789ABCDEF";
    for (text) |byte| switch (byte) {
        'a'...'z', 'A'...'Z', '0'...'9', '-', '.', '_', '~' => try output.append(allocator, byte),
        else => try output.appendSlice(allocator, &.{ '%', hex[byte >> 4], hex[byte & 0x0f] }),
    };
    return output.toOwnedSlice(allocator);
}

fn findNamedClass(classes: []const std.json.Value, name: []const u8) ?std.json.Value {
    for (classes) |class| {
        if (class != .object) continue;
        const metadata = class.object.get("metadata") orelse continue;
        if (metadata != .object) continue;
        const class_name = metadata.object.get("name") orelse continue;
        if (class_name == .string and std.mem.eql(u8, class_name.string, name)) return class;
    }
    return null;
}

fn controlRequest(
    allocator: std.mem.Allocator,
    io: Io,
    socket_path: []const u8,
    command: []const u8,
    payload: ?[]const u8,
) ![]u8 {
    if (@import("builtin").os.tag == .windows or !std.mem.startsWith(u8, socket_path, "/")) return error.ProxyUnixSocketRequired;
    const address = try Io.net.UnixAddress.init(socket_path);
    const stream = try address.connect(io);
    defer stream.close(io);
    var writer_buffer: [1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &writer_buffer);
    var writer = stream.writer(io, &writer_buffer);
    try writer.interface.writeAll(command);
    if (payload) |bytes| try writer.interface.writeAll(bytes);
    try writer.interface.flush();
    var reader_buffer: [4096]u8 = undefined;
    var reader = stream.reader(io, &reader_buffer);
    const line = try reader.interface.takeDelimiterExclusive('\n');
    return allocator.dupe(u8, line);
}

fn updateRouteStatuses(
    allocator: std.mem.Allocator,
    io: Io,
    client: *kube.Client,
    routes: []const std.json.Value,
    route_kind: []const u8,
    plural: []const u8,
    gateway_class: []const u8,
    gateways: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    conflicts: []const translate.Conflict,
) !void {
    for (routes) |route| {
        const metadata = objectField(route, "metadata") orelse continue;
        const namespace = stringField(metadata, "namespace", "default");
        const name = stringField(metadata, "name", "");
        if (name.len == 0) continue;
        const encoded_namespace = try percentEncode(allocator, namespace);
        defer allocator.free(encoded_namespace);
        const encoded_name = try percentEncode(allocator, name);
        defer allocator.free(encoded_name);
        const base_path = try std.fmt.allocPrint(allocator, "/apis/gateway.networking.k8s.io/v1/namespaces/{s}/{s}/{s}", .{ encoded_namespace, plural, encoded_name });
        defer allocator.free(base_path);
        const status_path = try std.fmt.allocPrint(allocator, "{s}/status", .{base_path});
        defer allocator.free(status_path);

        var current = route;
        for (0..2) |attempt| {
            const patch_body = try makeStatusPatch(allocator, io, current, route_kind, gateway_class, gateways, services, grants, namespaces, conflicts);
            if (patch_body == null) break;
            defer allocator.free(patch_body.?);
            const response = client.patch(status_path, patch_body.?) catch |err| {
                if (err != error.KubernetesConflict or attempt != 0) return err;
                const latest_bytes = client.get(base_path) catch |get_err| {
                    if (get_err == error.KubernetesResourceNotFound) break;
                    return get_err;
                };
                defer client.allocator.free(latest_bytes);
                current = try std.json.parseFromSliceLeaky(std.json.Value, allocator, latest_bytes, .{});
                continue;
            };
            client.allocator.free(response);
            break;
        }
    }
}

fn updateGatewayClassStatuses(allocator: std.mem.Allocator, io: Io, client: *kube.Client, classes: []const std.json.Value) !void {
    for (classes) |class| {
        const spec = objectField(class, "spec") orelse continue;
        if (!std.mem.eql(u8, stringField(spec, "controllerName", ""), "seimbang.io/gateway-controller")) continue;
        try updateGatewayClassStatus(allocator, io, client, class);
    }
}

fn updateGatewayClassStatus(allocator: std.mem.Allocator, io: Io, client: *kube.Client, class: std.json.Value) !void {
    const metadata = objectField(class, "metadata") orelse return;
    const name = stringField(metadata, "name", "");
    if (name.len == 0) return;
    const encoded_name = try percentEncode(allocator, name);
    defer allocator.free(encoded_name);
    const path = try std.fmt.allocPrint(allocator, "/apis/gateway.networking.k8s.io/v1/gatewayclasses/{s}", .{encoded_name});
    defer allocator.free(path);
    const status_path = try std.fmt.allocPrint(allocator, "{s}/status", .{path});
    defer allocator.free(status_path);
    try updateConditionStatus(allocator, io, client, class, path, status_path, &.{
        .{ .type = "Accepted", .status = "True", .reason = "Accepted", .message = "GatewayClass is managed by Seimbang." },
        .{ .type = "Programmed", .status = "True", .reason = "Programmed", .message = "Gateway configuration was acknowledged by the local proxy." },
    });
}

fn updateGatewayStatuses(
    allocator: std.mem.Allocator,
    io: Io,
    client: *kube.Client,
    gateways: []const std.json.Value,
    gateway_class: []const u8,
    routes: []const std.json.Value,
    grpc_routes: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    secrets: []const std.json.Value,
    gateway_addresses_json: []const u8,
) !void {
    for (gateways) |gateway| {
        const metadata = objectField(gateway, "metadata") orelse continue;
        const spec = objectField(gateway, "spec") orelse continue;
        if (!std.mem.eql(u8, stringField(spec, "gatewayClassName", ""), gateway_class)) continue;
        const namespace = stringField(metadata, "namespace", "default");
        const name = stringField(metadata, "name", "");
        if (name.len == 0) continue;
        const encoded_namespace = try percentEncode(allocator, namespace);
        defer allocator.free(encoded_namespace);
        const encoded_name = try percentEncode(allocator, name);
        defer allocator.free(encoded_name);
        const path = try std.fmt.allocPrint(allocator, "/apis/gateway.networking.k8s.io/v1/namespaces/{s}/gateways/{s}", .{ encoded_namespace, encoded_name });
        defer allocator.free(path);
        const status_path = try std.fmt.allocPrint(allocator, "{s}/status", .{path});
        defer allocator.free(status_path);
        var current = gateway;
        for (0..2) |attempt| {
            const patch_body = try makeGatewayStatusPatch(allocator, io, current, gateway_class, gateways, routes, grpc_routes, services, grants, namespaces, secrets, gateway_addresses_json);
            if (patch_body == null) break;
            defer allocator.free(patch_body.?);
            const response = client.patch(status_path, patch_body.?) catch |err| {
                if (err != error.KubernetesConflict or attempt != 0) return err;
                const latest_bytes = client.get(path) catch |get_err| {
                    if (get_err == error.KubernetesResourceNotFound) break;
                    return get_err;
                };
                defer client.allocator.free(latest_bytes);
                current = try std.json.parseFromSliceLeaky(std.json.Value, allocator, latest_bytes, .{});
                continue;
            };
            client.allocator.free(response);
            break;
        }
    }
}

fn supportedRouteKinds(allocator: std.mem.Allocator, listener: std.json.Value, protocol: []const u8) !RouteKindAssessment {
    var kinds: std.ArrayList(SupportedKind) = .empty;
    errdefer kinds.deinit(allocator);
    const http_listener = std.mem.eql(u8, protocol, "HTTP") or std.mem.eql(u8, protocol, "HTTPS");
    const configured = arrayField(objectField(listener, "allowedRoutes") orelse .null, "kinds");
    var has_http = false;
    var has_grpc = false;
    var valid = true;
    if (configured.len == 0) {
        if (http_listener) {
            try kinds.append(allocator, .{ .group = "gateway.networking.k8s.io", .kind = "HTTPRoute" });
            try kinds.append(allocator, .{ .group = "gateway.networking.k8s.io", .kind = "GRPCRoute" });
            has_http = true;
            has_grpc = true;
        }
    } else {
        for (configured) |configured_kind| {
            const kind = stringField(configured_kind, "kind", "");
            const group = stringField(configured_kind, "group", "gateway.networking.k8s.io");
            const supported_http = http_listener and std.mem.eql(u8, group, "gateway.networking.k8s.io") and std.mem.eql(u8, kind, "HTTPRoute");
            const supported_grpc = http_listener and std.mem.eql(u8, group, "gateway.networking.k8s.io") and std.mem.eql(u8, kind, "GRPCRoute");
            if (!supported_http and !supported_grpc) {
                valid = false;
                continue;
            }
            if (supported_http and !has_http) {
                try kinds.append(allocator, .{ .group = "gateway.networking.k8s.io", .kind = "HTTPRoute" });
                has_http = true;
            } else if (supported_grpc and !has_grpc) {
                try kinds.append(allocator, .{ .group = "gateway.networking.k8s.io", .kind = "GRPCRoute" });
                has_grpc = true;
            }
        }
    }
    return .{ .kinds = try kinds.toOwnedSlice(allocator), .has_http = has_http, .has_grpc = has_grpc, .valid = valid };
}

fn makeGatewayStatusPatch(
    result_allocator: std.mem.Allocator,
    io: Io,
    gateway: std.json.Value,
    gateway_class: []const u8,
    gateways: []const std.json.Value,
    routes: []const std.json.Value,
    grpc_routes: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    secrets: []const std.json.Value,
    gateway_addresses_json: []const u8,
) !?[]u8 {
    var arena = std.heap.ArenaAllocator.init(result_allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    const metadata = objectField(gateway, "metadata") orelse return null;
    const resource_version = stringField(metadata, "resourceVersion", "");
    if (resource_version.len == 0) return error.KubernetesResourceVersionMissing;
    const generation_value = objectField(metadata, "generation") orelse .null;
    const generation = if (generation_value == .integer) generation_value.integer else 0;
    const gateway_namespace = stringField(metadata, "namespace", "default");
    const gateway_name = stringField(metadata, "name", "");
    const current_status = objectField(gateway, "status") orelse .null;
    const spec = objectField(gateway, "spec") orelse .null;
    const infrastructure = objectField(spec, "infrastructure") orelse .null;
    const invalid_parameters = objectField(infrastructure, "parametersRef") != null;
    var listeners: std.ArrayList(GatewayListenerStatus) = .empty;
    defer listeners.deinit(allocator);
    var accepted_listeners: usize = 0;
    var rejected_listeners: usize = 0;
    var programmed_listeners: usize = 0;
    for (arrayField(spec, "listeners")) |listener| {
        const name = stringField(listener, "name", "");
        if (name.len == 0) continue;
        const protocol = stringField(listener, "protocol", "");
        const port_value = objectField(listener, "port") orelse .null;
        const port_ok = port_value == .integer and port_value.integer > 0 and port_value.integer <= 65535;
        const protocol_supported = port_ok and (std.mem.eql(u8, protocol, "HTTP") or std.mem.eql(u8, protocol, "HTTPS"));
        const route_kinds = try supportedRouteKinds(allocator, listener, protocol);
        const refs = if (protocol_supported and route_kinds.valid)
            (if (std.mem.eql(u8, protocol, "HTTPS")) try gatewayListenerRefsAssessment(allocator, listener, gateway_namespace, grants, secrets) else ListenerRefsAssessment{ .ok = true, .reason = "ResolvedRefs" })
        else
            ListenerRefsAssessment{ .ok = false, .reason = if (!route_kinds.valid) "InvalidRouteKinds" else "ResolvedRefs" };
        const supported = protocol_supported;
        if (supported) accepted_listeners += 1 else rejected_listeners += 1;
        if (supported and refs.ok) programmed_listeners += 1;
        const accepted_status = if (supported) "True" else "False";
        const refs_resolved = refs.ok;
        const resolved_status = if (refs_resolved) "True" else "False";
        const programmed_status = if (supported and refs_resolved) "True" else "False";
        const accepted_reason = if (supported) "Accepted" else "UnsupportedProtocol";
        const resolved_reason = refs.reason;
        const programmed_reason = if (supported and refs_resolved) "Programmed" else "Invalid";
        const previous = findPreviousListener(current_status, name);
        const conditions = [_]RouteCondition{
            .{
                .type = "Accepted",
                .status = accepted_status,
                .observedGeneration = generation,
                .lastTransitionTime = try transitionTime(allocator, io, previous, "Accepted", accepted_status, accepted_reason),
                .reason = accepted_reason,
                .message = if (supported) "Listener configuration is supported." else "Listener protocol or port is unsupported.",
            },
            .{
                .type = "ResolvedRefs",
                .status = resolved_status,
                .observedGeneration = generation,
                .lastTransitionTime = try transitionTime(allocator, io, previous, "ResolvedRefs", resolved_status, resolved_reason),
                .reason = resolved_reason,
                .message = if (refs_resolved) "Listener references resolved." else if (std.mem.eql(u8, resolved_reason, "InvalidRouteKinds")) "One or more listener route kinds are unsupported." else if (std.mem.eql(u8, resolved_reason, "RefNotPermitted")) "TLS certificate reference is not permitted by a ReferenceGrant." else "TLS certificate reference is missing or invalid.",
            },
            .{
                .type = "Programmed",
                .status = programmed_status,
                .observedGeneration = generation,
                .lastTransitionTime = try transitionTime(allocator, io, previous, "Programmed", programmed_status, programmed_reason),
                .reason = programmed_reason,
                .message = if (supported and refs_resolved) "Listener configuration was acknowledged by the local proxy." else "Listener was not programmed because protocol or certificate reference is invalid.",
            },
        };
        const attached_routes = if (supported) countAttachedRoutes(
            listener,
            gateway_namespace,
            gateway_name,
            gateway_class,
            gateways,
            routes,
            grpc_routes,
            services,
            grants,
            namespaces,
            route_kinds.has_http,
            route_kinds.has_grpc,
        ) else 0;
        try listeners.append(allocator, .{
            .name = name,
            .attachedRoutes = attached_routes,
            .supportedKinds = if (supported) route_kinds.kinds else &.{},
            .conditions = try allocator.dupe(RouteCondition, &conditions),
        });
    }

    const gateway_accepted_status = if (invalid_parameters or accepted_listeners == 0) "False" else "True";
    const gateway_accepted_reason = if (invalid_parameters) "InvalidParameters" else if (rejected_listeners != 0 or accepted_listeners == 0) "ListenersNotValid" else "Accepted";
    const gateway_programmed_status = if (!invalid_parameters and programmed_listeners != 0) "True" else "False";
    const gateway_programmed_reason = if (gateway_programmed_status[0] == 'T') "Programmed" else if (invalid_parameters) "InvalidParameters" else "ListenersNotValid";
    const gateway_conditions = [_]RouteCondition{
        .{
            .type = "Accepted",
            .status = gateway_accepted_status,
            .observedGeneration = generation,
            .lastTransitionTime = try transitionTime(allocator, io, current_status, "Accepted", gateway_accepted_status, gateway_accepted_reason),
            .reason = gateway_accepted_reason,
            .message = if (invalid_parameters) "Gateway infrastructure parameters are unsupported." else if (accepted_listeners == 0) "No listeners are supported." else if (rejected_listeners != 0) "One or more listeners are unsupported." else "Gateway is managed by Seimbang.",
        },
        .{
            .type = "Programmed",
            .status = gateway_programmed_status,
            .observedGeneration = generation,
            .lastTransitionTime = try transitionTime(allocator, io, current_status, "Programmed", gateway_programmed_status, gateway_programmed_reason),
            .reason = gateway_programmed_reason,
            .message = if (gateway_programmed_status[0] == 'T') "Gateway configuration was acknowledged by the local proxy." else "Gateway has no valid programmed listeners.",
        },
    };

    const configured_addresses_value = std.json.parseFromSliceLeaky(std.json.Value, allocator, gateway_addresses_json, .{}) catch .null;
    const configured_addresses = if (configured_addresses_value == .array) configured_addresses_value.array.items else &.{};
    var allocated_address: [1]std.json.Value = undefined;
    const addresses = blk: {
        const requested = arrayField(spec, "addresses");
        if (requested.len != 0) break :blk requested;
        const existing = arrayField(current_status, "addresses");
        if (translate.gatewayAddressValue(gateway, gateways, gateway_class, configured_addresses)) |address| {
            allocated_address[0] = address;
            break :blk &allocated_address;
        }
        if (existing.len != 0) break :blk existing;
        break :blk configured_addresses;
    };
    const addresses_json = try std.json.Stringify.valueAlloc(allocator, addresses, .{});
    defer allocator.free(addresses_json);
    const current_addresses_json = try std.json.Stringify.valueAlloc(allocator, arrayField(current_status, "addresses"), .{});
    defer allocator.free(current_addresses_json);
    const conditions_json = try std.json.Stringify.valueAlloc(allocator, gateway_conditions, .{});
    defer allocator.free(conditions_json);
    const current_conditions_json = try std.json.Stringify.valueAlloc(allocator, arrayField(current_status, "conditions"), .{});
    defer allocator.free(current_conditions_json);
    const listeners_json = try std.json.Stringify.valueAlloc(allocator, listeners.items, .{});
    defer allocator.free(listeners_json);
    const current_listeners_json = try std.json.Stringify.valueAlloc(allocator, arrayField(current_status, "listeners"), .{});
    defer allocator.free(current_listeners_json);
    if (std.mem.eql(u8, addresses_json, current_addresses_json) and
        std.mem.eql(u8, conditions_json, current_conditions_json) and
        std.mem.eql(u8, listeners_json, current_listeners_json)) return null;
    const serialized = try std.json.Stringify.valueAlloc(allocator, GatewayStatusPatch{
        .metadata = .{ .resourceVersion = resource_version },
        .status = .{ .addresses = if (addresses.len == 0) null else addresses, .conditions = &gateway_conditions, .listeners = listeners.items },
    }, .{ .emit_null_optional_fields = false });
    return try result_allocator.dupe(u8, serialized);
}

fn findPreviousListener(status: std.json.Value, name: []const u8) ?std.json.Value {
    for (arrayField(status, "listeners")) |listener| {
        if (std.mem.eql(u8, stringField(listener, "name", ""), name)) return listener;
    }
    return null;
}

fn gatewayListenerRefsAssessment(allocator: std.mem.Allocator, listener: std.json.Value, gateway_namespace: []const u8, grants: []const std.json.Value, secrets: []const std.json.Value) !ListenerRefsAssessment {
    const tls_config = objectField(listener, "tls") orelse return .{ .ok = false, .reason = "InvalidCertificateRef" };
    const refs = arrayField(tls_config, "certificateRefs");
    if (refs.len == 0) return .{ .ok = false, .reason = "InvalidCertificateRef" };
    for (refs) |reference| {
        const name = stringField(reference, "name", "");
        const namespace = stringField(reference, "namespace", gateway_namespace);
        if (name.len == 0 or !std.mem.eql(u8, stringField(reference, "kind", "Secret"), "Secret") or !std.mem.eql(u8, stringField(reference, "group", ""), "")) return .{ .ok = false, .reason = "InvalidCertificateRef" };
        if (!std.mem.eql(u8, namespace, gateway_namespace) and !controllerReferenceAllowed(
            grants,
            "gateway.networking.k8s.io",
            "Gateway",
            gateway_namespace,
            "",
            "Secret",
            namespace,
            name,
        )) return .{ .ok = false, .reason = "RefNotPermitted" };
        const secret = findSecret(secrets, namespace, name) orelse return .{ .ok = false, .reason = "InvalidCertificateRef" };
        if (!std.mem.eql(u8, stringField(secret, "type", ""), "kubernetes.io/tls")) return .{ .ok = false, .reason = "InvalidCertificateRef" };
        const data = objectField(secret, "data") orelse return .{ .ok = false, .reason = "InvalidCertificateRef" };
        if (!try translate.tlsPemMaterialValid(allocator, stringField(data, "tls.crt", ""), stringField(data, "tls.key", ""))) return .{ .ok = false, .reason = "InvalidCertificateRef" };
    }
    return .{ .ok = true, .reason = "ResolvedRefs" };
}

fn findSecret(secrets: []const std.json.Value, namespace: []const u8, name: []const u8) ?std.json.Value {
    for (secrets) |secret| {
        const metadata = objectField(secret, "metadata") orelse continue;
        if (std.mem.eql(u8, stringField(metadata, "namespace", "default"), namespace) and
            std.mem.eql(u8, stringField(metadata, "name", ""), name)) return secret;
    }
    return null;
}

fn countAttachedRoutes(
    listener: std.json.Value,
    gateway_namespace: []const u8,
    gateway_name: []const u8,
    gateway_class: []const u8,
    gateways: []const std.json.Value,
    http_routes: []const std.json.Value,
    grpc_routes: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    allow_http: bool,
    allow_grpc: bool,
) u32 {
    return (if (allow_http) countAttachedRouteKind(listener, gateway_namespace, gateway_name, gateway_class, gateways, http_routes, services, grants, namespaces, "HTTPRoute") else 0) +
        (if (allow_grpc) countAttachedRouteKind(listener, gateway_namespace, gateway_name, gateway_class, gateways, grpc_routes, services, grants, namespaces, "GRPCRoute") else 0);
}

fn countAttachedRouteKind(
    listener: std.json.Value,
    gateway_namespace: []const u8,
    gateway_name: []const u8,
    gateway_class: []const u8,
    gateways: []const std.json.Value,
    routes: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    route_kind: []const u8,
) u32 {
    const section = stringField(listener, "name", "");
    var count: u32 = 0;
    for (routes) |route| {
        const spec = objectField(route, "spec") orelse continue;
        for (arrayField(spec, "parentRefs")) |parent| {
            const route_metadata = objectField(route, "metadata") orelse .null;
            if (!std.mem.eql(u8, stringField(parent, "name", ""), gateway_name) or
                !std.mem.eql(u8, stringField(parent, "namespace", stringField(route_metadata, "namespace", "default")), gateway_namespace) or
                !std.mem.eql(u8, stringField(parent, "group", "gateway.networking.k8s.io"), "gateway.networking.k8s.io") or
                !std.mem.eql(u8, stringField(parent, "kind", "Gateway"), "Gateway")) continue;
            const parent_section = stringField(parent, "sectionName", "");
            if (parent_section.len != 0 and !std.mem.eql(u8, parent_section, section)) continue;
            const assessment = translate.assessParentForListener(route, parent, gateway_class, gateways, services, grants, namespaces, route_kind, section);
            if (assessment.accepted) count += 1;
            break;
        }
    }
    return count;
}

fn updateConditionStatus(
    allocator: std.mem.Allocator,
    io: Io,
    client: *kube.Client,
    initial: std.json.Value,
    base_path: []const u8,
    status_path: []const u8,
    desired: []const ConditionSpec,
) !void {
    var current = initial;
    for (0..2) |attempt| {
        const patch_body = try makeConditionsPatch(allocator, io, current, desired);
        if (patch_body == null) break;
        defer allocator.free(patch_body.?);
        const response = client.patch(status_path, patch_body.?) catch |err| {
            if (err != error.KubernetesConflict or attempt != 0) return err;
            const latest_bytes = client.get(base_path) catch |get_err| {
                if (get_err == error.KubernetesResourceNotFound) break;
                return get_err;
            };
            defer client.allocator.free(latest_bytes);
            current = try std.json.parseFromSliceLeaky(std.json.Value, allocator, latest_bytes, .{});
            continue;
        };
        client.allocator.free(response);
        break;
    }
}

fn makeConditionsPatch(allocator: std.mem.Allocator, io: Io, object: std.json.Value, desired: []const ConditionSpec) !?[]u8 {
    const metadata = objectField(object, "metadata") orelse return null;
    const resource_version = stringField(metadata, "resourceVersion", "");
    if (resource_version.len == 0) return error.KubernetesResourceVersionMissing;
    const generation_value = objectField(metadata, "generation") orelse .null;
    const generation = if (generation_value == .integer) generation_value.integer else 0;
    const current_status = objectField(object, "status") orelse .null;
    var conditions: std.ArrayList(RouteCondition) = .empty;
    defer conditions.deinit(allocator);
    for (desired) |condition| {
        const timestamp = try transitionTime(allocator, io, current_status, condition.type, condition.status, condition.reason);
        try conditions.append(allocator, .{
            .type = condition.type,
            .status = condition.status,
            .observedGeneration = generation,
            .lastTransitionTime = timestamp,
            .reason = condition.reason,
            .message = condition.message,
        });
    }
    const desired_json = try std.json.Stringify.valueAlloc(allocator, conditions.items, .{});
    defer allocator.free(desired_json);
    const current_json = try std.json.Stringify.valueAlloc(allocator, arrayField(current_status, "conditions"), .{});
    defer allocator.free(current_json);
    if (std.mem.eql(u8, desired_json, current_json)) return null;
    return try std.json.Stringify.valueAlloc(allocator, ConditionsPatch{
        .metadata = .{ .resourceVersion = resource_version },
        .status = .{ .conditions = conditions.items },
    }, .{});
}

fn makeStatusPatch(
    allocator: std.mem.Allocator,
    io: Io,
    route: std.json.Value,
    route_kind: []const u8,
    gateway_class: []const u8,
    gateways: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    conflicts: []const translate.Conflict,
) !?[]u8 {
    const metadata = objectField(route, "metadata") orelse return null;
    const resource_version = stringField(metadata, "resourceVersion", "");
    if (resource_version.len == 0) return error.KubernetesResourceVersionMissing;
    const generation_value = objectField(metadata, "generation") orelse .null;
    const generation = if (generation_value == .integer) generation_value.integer else 0;
    const current_status = objectField(route, "status") orelse .null;
    const current_parents = objectField(current_status, "parents") orelse std.json.Value{ .array = .init(allocator) };
    const route_namespace = stringField(metadata, "namespace", "default");
    const conflict = findRouteConflict(conflicts, route_kind, route_namespace, stringField(metadata, "name", ""));

    var parents: std.json.Array = .init(allocator);
    defer parents.deinit();
    if (current_parents == .array) for (current_parents.array.items) |entry| {
        if (!std.mem.eql(u8, stringField(entry, "controllerName", ""), "seimbang.io/gateway-controller")) try parents.append(entry);
    };

    for (arrayField(objectField(route, "spec") orelse .null, "parentRefs")) |parent_ref| {
        const previous = findPreviousParent(current_parents, parent_ref, route_namespace);
        const assessment = translate.assessParent(route, parent_ref, gateway_class, gateways, services, grants, namespaces, route_kind);
        const accepted_status = if (assessment.accepted) "True" else "False";
        const resolved_status = if (assessment.resolved_refs) "True" else "False";
        const programmed = assessment.accepted and assessment.resolved_refs and conflict == null;
        const programmed_status = if (programmed) "True" else "False";
        const accepted_time = try transitionTime(allocator, io, previous, "Accepted", accepted_status, assessment.accepted_reason);
        const resolved_time = try transitionTime(allocator, io, previous, "ResolvedRefs", resolved_status, assessment.resolved_refs_reason);
        const programmed_reason = if (programmed) "Programmed" else if (!assessment.accepted) assessment.accepted_reason else if (!assessment.resolved_refs) assessment.resolved_refs_reason else "RouteConflict";
        const programmed_time = try transitionTime(allocator, io, previous, "Programmed", programmed_status, programmed_reason);
        const conflict_message = if (conflict) |winner|
            try std.fmt.allocPrint(allocator, "Route match is shadowed by older {s} {s}/{s}; older route takes precedence.", .{ winner.winner_kind, winner.winner_namespace, winner.winner_name })
        else
            "";
        const conditions = [_]RouteCondition{
            .{
                .type = "Accepted",
                .status = accepted_status,
                .observedGeneration = generation,
                .lastTransitionTime = accepted_time,
                .reason = assessment.accepted_reason,
                .message = if (assessment.accepted) "Route attached to Gateway listener." else "Route did not match an allowed Gateway listener.",
            },
            .{
                .type = "ResolvedRefs",
                .status = resolved_status,
                .observedGeneration = generation,
                .lastTransitionTime = resolved_time,
                .reason = assessment.resolved_refs_reason,
                .message = if (assessment.resolved_refs) "All backend references resolved." else "One or more backend references are invalid or unauthorized.",
            },
            .{
                .type = "Programmed",
                .status = programmed_status,
                .observedGeneration = generation,
                .lastTransitionTime = programmed_time,
                .reason = programmed_reason,
                .message = if (programmed) "Route configuration was acknowledged by the local proxy." else if (conflict != null) conflict_message else "Route was not programmed because it is unattached or has unresolved references.",
            },
        };
        const parent_status = ParentStatus{
            .parentRef = parent_ref,
            .controllerName = "seimbang.io/gateway-controller",
            .conditions = &conditions,
        };
        const json = try std.json.Stringify.valueAlloc(allocator, parent_status, .{});
        defer allocator.free(json);
        const value = try std.json.parseFromSliceLeaky(std.json.Value, allocator, json, .{});
        try parents.append(value);
    }

    const desired_json = try std.json.Stringify.valueAlloc(allocator, parents.items, .{});
    defer allocator.free(desired_json);
    const current_json = try std.json.Stringify.valueAlloc(allocator, current_parents, .{});
    defer allocator.free(current_json);
    if (std.mem.eql(u8, desired_json, current_json)) return null;
    return try std.json.Stringify.valueAlloc(allocator, StatusPatch{
        .metadata = .{ .resourceVersion = resource_version },
        .status = .{ .parents = parents.items },
    }, .{});
}

fn findRouteConflict(conflicts: []const translate.Conflict, route_kind: []const u8, namespace: []const u8, name: []const u8) ?translate.Conflict {
    for (conflicts) |conflict| {
        if (std.mem.eql(u8, conflict.route_kind, route_kind) and
            std.mem.eql(u8, conflict.namespace, namespace) and
            std.mem.eql(u8, conflict.name, name)) return conflict;
    }
    return null;
}

fn findPreviousParent(current_parents: std.json.Value, parent_ref: std.json.Value, route_namespace: []const u8) ?std.json.Value {
    if (current_parents != .array) return null;
    for (current_parents.array.items) |entry| {
        if (!std.mem.eql(u8, stringField(entry, "controllerName", ""), "seimbang.io/gateway-controller")) continue;
        const old_ref = objectField(entry, "parentRef") orelse continue;
        if (std.mem.eql(u8, stringField(old_ref, "name", ""), stringField(parent_ref, "name", "")) and
            std.mem.eql(u8, stringField(old_ref, "namespace", route_namespace), stringField(parent_ref, "namespace", route_namespace)) and
            std.mem.eql(u8, stringField(old_ref, "sectionName", ""), stringField(parent_ref, "sectionName", ""))) return entry;
    }
    return null;
}

fn transitionTime(allocator: std.mem.Allocator, io: Io, previous: ?std.json.Value, condition_type: []const u8, status: []const u8, reason: []const u8) ![]const u8 {
    if (previous) |parent| {
        for (arrayField(parent, "conditions")) |condition| {
            if (std.mem.eql(u8, stringField(condition, "type", ""), condition_type) and
                std.mem.eql(u8, stringField(condition, "status", ""), status) and
                std.mem.eql(u8, stringField(condition, "reason", ""), reason))
            {
                const timestamp = stringField(condition, "lastTransitionTime", "");
                if (timestamp.len != 0) return timestamp;
            }
        }
    }
    const raw = Io.Clock.real.now(io).nanoseconds;
    if (raw < 0) return error.ClockBeforeUnixEpoch;
    const seconds: u64 = @intCast(@divTrunc(raw, std.time.ns_per_s));
    const epoch = std.time.epoch.EpochSeconds{ .secs = seconds };
    const year_day = epoch.getEpochDay().calculateYearDay();
    const month_day = year_day.calculateMonthDay();
    const day_seconds = epoch.getDaySeconds();
    return std.fmt.allocPrint(allocator, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}Z", .{
        year_day.year,
        month_day.month.numeric(),
        month_day.day_index + 1,
        day_seconds.getHoursIntoDay(),
        day_seconds.getMinutesIntoHour(),
        day_seconds.getSecondsIntoMinute(),
    });
}

test "Kubernetes continuation query values are escaped" {
    const escaped = try percentEncode(std.testing.allocator, "a+/=");
    defer std.testing.allocator.free(escaped);
    try std.testing.expectEqualStrings("a%2B%2F%3D", escaped);
}

test "shadowed duplicate route reports Programmed false with RouteConflict" {
    const allocator = std.testing.allocator;
    const route_json = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1,\"name\":\"newer\",\"namespace\":\"apps\"},\"spec\":{\"parentRefs\":[{\"name\":\"public\",\"namespace\":\"edge\",\"sectionName\":\"http\"}],\"rules\":[{\"backendRefs\":[{\"name\":\"api\",\"port\":8080}]}]}}", .{});
    defer route_json.deinit();
    const gateway_json = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"namespace\":\"edge\",\"name\":\"public\"},\"spec\":{\"gatewayClassName\":\"seimbang\",\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\",\"allowedRoutes\":{\"namespaces\":{\"from\":\"All\"}}}]}}", .{});
    defer gateway_json.deinit();
    const service_json = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"namespace\":\"apps\",\"name\":\"api\"},\"spec\":{\"ports\":[{\"port\":8080}]}}", .{});
    defer service_json.deinit();
    const gateways = [_]std.json.Value{gateway_json.value};
    const services = [_]std.json.Value{service_json.value};
    const conflicts = [_]translate.Conflict{.{
        .route_kind = "HTTPRoute",
        .namespace = "apps",
        .name = "newer",
        .winner_kind = "HTTPRoute",
        .winner_namespace = "apps",
        .winner_name = "older",
    }};
    var status_arena = std.heap.ArenaAllocator.init(allocator);
    defer status_arena.deinit();
    const patch = (try makeStatusPatch(status_arena.allocator(), std.testing.io, route_json.value, "HTTPRoute", "seimbang", &gateways, &services, &.{}, &.{}, &conflicts)) orelse return error.ExpectedStatusPatch;
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const conditions = parsed.value.object.get("status").?.object.get("parents").?.array.items[0].object.get("conditions").?.array.items;
    try std.testing.expectEqualStrings("True", conditions[0].object.get("status").?.string);
    try std.testing.expectEqualStrings("True", conditions[1].object.get("status").?.string);
    try std.testing.expectEqualStrings("False", conditions[2].object.get("status").?.string);
    try std.testing.expectEqualStrings("RouteConflict", conditions[2].object.get("reason").?.string);
    try std.testing.expect(std.mem.indexOf(u8, conditions[2].object.get("message").?.string, "apps/older") != null);
}

test "Gateway status publishes requested addresses" {
    const allocator = std.testing.allocator;
    const input = try std.json.parseFromSlice(
        std.json.Value,
        allocator,
        "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1,\"name\":\"public\",\"namespace\":\"seimbang-system\"}," ++
            "\"spec\":{\"gatewayClassName\":\"seimbang\",\"addresses\":[{\"type\":\"IPAddress\",\"value\":\"127.0.0.1\"}]," ++
            "\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\"}]}}",
        .{},
    );
    defer input.deinit();
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, input.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, "[]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const status = parsed.value.object.get("status") orelse return error.MissingStatus;
    const addresses = status.object.get("addresses") orelse return error.MissingAddresses;
    try std.testing.expectEqual(@as(usize, 1), addresses.array.items.len);
    try std.testing.expectEqualStrings("127.0.0.1", addresses.array.items[0].object.get("value").?.string);
}

test "Gateway status omits addresses when none were allocated" {
    const allocator = std.testing.allocator;
    const input = try std.json.parseFromSlice(
        std.json.Value,
        allocator,
        "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1},\"spec\":{\"listeners\":[{\"name\":\"https\",\"port\":443,\"protocol\":\"HTTPS\",\"tls\":{\"certificateRefs\":[{\"name\":\"missing\"}]}}]}}",
        .{},
    );
    defer input.deinit();
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, input.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, "[]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const status = parsed.value.object.get("status") orelse return error.MissingStatus;
    try std.testing.expect(status.object.get("addresses") == null);
    const listeners = status.object.get("listeners") orelse return error.MissingListeners;
    const conditions = listeners.array.items[0].object.get("conditions") orelse return error.MissingConditions;
    try std.testing.expectEqualStrings("False", conditions.array.items[2].object.get("status").?.string);
}

test "Gateway status uses configured addresses when resource has no address" {
    const allocator = std.testing.allocator;
    const input = try std.json.parseFromSlice(
        std.json.Value,
        allocator,
        "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1},\"spec\":{\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\"}]}}",
        .{},
    );
    defer input.deinit();
    const addresses = "[{\"type\":\"IPAddress\",\"value\":\"127.0.0.1\"}]";
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, input.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, addresses)) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const status = parsed.value.object.get("status") orelse return error.MissingStatus;
    const got = status.object.get("addresses") orelse return error.MissingAddresses;
    try std.testing.expectEqual(@as(usize, 1), got.array.items.len);
    try std.testing.expectEqualStrings("127.0.0.1", got.array.items[0].object.get("value").?.string);
}

test "Gateway status allocates stable address from configured pool" {
    const allocator = std.testing.allocator;
    const gateways_json = try std.json.parseFromSlice(std.json.Value, allocator, "[{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1,\"name\":\"first\",\"namespace\":\"apps\"},\"spec\":{\"gatewayClassName\":\"seimbang\",\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\"}]}}," ++
        "{\"metadata\":{\"resourceVersion\":\"2\",\"generation\":1,\"name\":\"second\",\"namespace\":\"apps\"},\"spec\":{\"gatewayClassName\":\"seimbang\",\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\"}]}}]", .{});
    defer gateways_json.deinit();
    const gateways = gateways_json.value.array.items;
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, gateways[1], "seimbang", gateways, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, "[{\"type\":\"IPAddress\",\"value\":\"127.0.0.1\"},{\"type\":\"IPAddress\",\"value\":\"127.0.0.2\"}]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const addresses = parsed.value.object.get("status").?.object.get("addresses").?.array.items;
    try std.testing.expectEqualStrings("127.0.0.2", addresses[0].object.get("value").?.string);
}

test "malformed Gateway certificate sets listener resolution and programming false" {
    const allocator = std.testing.allocator;
    const gateway = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1,\"name\":\"secure\",\"namespace\":\"apps\"},\"spec\":{\"gatewayClassName\":\"seimbang\",\"listeners\":[{\"name\":\"https\",\"port\":443,\"protocol\":\"HTTPS\",\"tls\":{\"certificateRefs\":[{\"kind\":\"Secret\",\"name\":\"bad\"}]}}]}}", .{});
    defer gateway.deinit();
    const secret = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"namespace\":\"apps\",\"name\":\"bad\"},\"type\":\"kubernetes.io/tls\",\"data\":{\"tls.crt\":\"bm90IFBFTQ==\",\"tls.key\":\"YmFkIGtleQ==\"}}", .{});
    defer secret.deinit();
    const secrets = [_]std.json.Value{secret.value};
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, gateway.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &secrets, "[]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const listener_conditions = parsed.value.object.get("status").?.object.get("listeners").?.array.items[0].object.get("conditions").?.array.items;
    try std.testing.expectEqualStrings("False", listener_conditions[1].object.get("status").?.string);
    try std.testing.expectEqualStrings("False", listener_conditions[2].object.get("status").?.string);
}

test "unsupported Gateway listener affects aggregate Accepted status" {
    const allocator = std.testing.allocator;
    const gateway = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1},\"spec\":{\"gatewayClassName\":\"seimbang\",\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\"},{\"name\":\"invalid\",\"port\":1111,\"protocol\":\"INVALID\"}]}}", .{});
    defer gateway.deinit();
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, gateway.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, "[]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const status = parsed.value.object.get("status").?;
    const gateway_conditions = status.object.get("conditions").?.array.items;
    try std.testing.expectEqualStrings("True", gateway_conditions[0].object.get("status").?.string);
    try std.testing.expectEqualStrings("ListenersNotValid", gateway_conditions[0].object.get("reason").?.string);
    const listener_status = status.object.get("listeners").?.array.items[1];
    const accepted = listener_status.object.get("conditions").?.array.items[0];
    try std.testing.expectEqualStrings("False", accepted.object.get("status").?.string);
    try std.testing.expectEqualStrings("UnsupportedProtocol", accepted.object.get("reason").?.string);
}

test "Gateway listener rejects unsupported route kinds and reports supported subset" {
    const allocator = std.testing.allocator;
    const gateway = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1},\"spec\":{\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\",\"allowedRoutes\":{\"kinds\":[{\"kind\":\"InvalidRoute\"},{\"kind\":\"HTTPRoute\"}]}}]}}", .{});
    defer gateway.deinit();
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, gateway.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, "[]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const listener = parsed.value.object.get("status").?.object.get("listeners").?.array.items[0];
    const conditions = listener.object.get("conditions").?.array.items;
    try std.testing.expectEqualStrings("False", conditions[1].object.get("status").?.string);
    try std.testing.expectEqualStrings("InvalidRouteKinds", conditions[1].object.get("reason").?.string);
    const kinds = listener.object.get("supportedKinds").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), kinds.len);
    try std.testing.expectEqualStrings("HTTPRoute", kinds[0].object.get("kind").?.string);
}

test "Gateway invalid infrastructure parameters are not accepted" {
    const allocator = std.testing.allocator;
    const gateway = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1},\"spec\":{\"infrastructure\":{\"parametersRef\":{\"group\":\"invalid.io\",\"kind\":\"InvalidParameters\",\"name\":\"invalid\"}},\"listeners\":[{\"name\":\"http\",\"port\":80,\"protocol\":\"HTTP\"}]}}", .{});
    defer gateway.deinit();
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, gateway.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, "[]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const condition = parsed.value.object.get("status").?.object.get("conditions").?.array.items[0];
    try std.testing.expectEqualStrings("False", condition.object.get("status").?.string);
    try std.testing.expectEqualStrings("InvalidParameters", condition.object.get("reason").?.string);
}

test "cross-namespace Gateway certificate without ReferenceGrant reports RefNotPermitted" {
    const allocator = std.testing.allocator;
    const gateway = try std.json.parseFromSlice(std.json.Value, allocator, "{\"metadata\":{\"resourceVersion\":\"1\",\"generation\":1,\"namespace\":\"gateways\"},\"spec\":{\"listeners\":[{\"name\":\"https\",\"port\":443,\"protocol\":\"HTTPS\",\"tls\":{\"certificateRefs\":[{\"kind\":\"Secret\",\"name\":\"cert\",\"namespace\":\"certs\"}]}}]}}", .{});
    defer gateway.deinit();
    const patch = (try makeGatewayStatusPatch(allocator, std.testing.io, gateway.value, "seimbang", &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, &.{}, "[]")) orelse return error.ExpectedStatusPatch;
    defer allocator.free(patch);
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, patch, .{});
    defer parsed.deinit();
    const conditions = parsed.value.object.get("status").?.object.get("listeners").?.array.items[0].object.get("conditions").?.array.items;
    try std.testing.expectEqualStrings("False", conditions[1].object.get("status").?.string);
    try std.testing.expectEqualStrings("RefNotPermitted", conditions[1].object.get("reason").?.string);
}
