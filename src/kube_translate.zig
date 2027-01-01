//! Translate a bounded snapshot of core Gateway API resources into proxy JSON.
const std = @import("std");
const A = std.mem.Allocator;
const config = @import("config.zig");

const Certificate = struct { host: ?[]const u8 = null, verify_hostname: bool = false, cert_pem: []const u8, key_pem: []u8 };
const Listener = struct { name: []const u8, address: []const u8, tls: bool = false, h2c: bool = false, certificates: []const Certificate = &.{} };
const Backend = struct { group: []const u8, weight: u32 };
const Route = struct {
    listener: []const u8,
    host: []const u8,
    path_prefix: ?[]const u8 = null,
    path_exact: ?[]const u8 = null,
    grpc_route: bool = false,
    grpc_service: ?[]const u8 = null,
    grpc_method: ?[]const u8 = null,
    header_matches: []const config.HeaderMatch = &.{},
    request_header_modifier: ?std.json.Value = null,
    response_header_modifier: ?std.json.Value = null,
    redirect: ?config.Redirect = null,
    backends: []const Backend,
};
const Group = struct { name: []const u8, protocol: []const u8 = "http1", endpoints: []const []const u8 };
const Control = struct { socket: []const u8 };
const Admin = struct { address: []const u8 };
const Probe = struct { address: []const u8 };
/// A route whose equal match lost to an older route during translation.
pub const Conflict = struct {
    route_kind: []const u8,
    namespace: []const u8,
    name: []const u8,
    winner_kind: []const u8,
    winner_namespace: []const u8,
    winner_name: []const u8,
};
const RouteSource = struct { kind: []const u8, namespace: []const u8, name: []const u8 };
const Snapshot = struct {
    schema_version: u32 = 1,
    listeners: []const Listener,
    routes: []const Route,
    backend_groups: []const Group,
    conflicts: []const Conflict = &.{},
    control: ?Control = null,
    admin: ?Admin = null,
    probe: ?Probe = null,
};

pub const RouteAssessment = struct {
    accepted: bool,
    resolved_refs: bool,
    accepted_reason: []const u8,
    resolved_refs_reason: []const u8,
};

const Refs = struct {
    root: std.json.Value,
    alloc: A,

    fn get(self: Refs, value: std.json.Value, key: []const u8) ?std.json.Value {
        _ = self;
        if (value != .object) return null;
        return value.object.get(key);
    }
    fn str(self: Refs, value: std.json.Value, key: []const u8, fallback: []const u8) []const u8 {
        _ = self;
        if (value != .object) return fallback;
        const v = value.object.get(key) orelse return fallback;
        return if (v == .string) v.string else fallback;
    }
    fn integer(self: Refs, value: std.json.Value, key: []const u8, fallback: i64) i64 {
        _ = self;
        if (value != .object) return fallback;
        const v = value.object.get(key) orelse return fallback;
        return if (v == .integer) v.integer else fallback;
    }
};

/// Input is an aggregate of Gateway API and core endpoint resources.
pub fn compile(allocator: A, input: []const u8) ![]u8 {
    if (input.len > 8 << 20) return error.KubernetesSnapshotTooLarge;
    const parsed = try std.json.parseFromSlice(std.json.Value, allocator, input, .{ .allocate = .alloc_always });
    defer {
        if (parsed.value == .object) {
            if (parsed.value.object.getPtr("secrets")) |secrets| {
                if (secrets.* == .array) for (secrets.array.items) |secret| wipeSecretKey(secret);
            }
        }
        parsed.deinit();
    }
    if (parsed.value != .object) return error.InvalidKubernetesSnapshot;
    const refs = Refs{ .root = parsed.value, .alloc = allocator };
    const gateway_class = refs.get(parsed.value, "gateway_class") orelse return error.GatewayClassMissing;
    const controller_name = refs.str(refs.get(gateway_class, "spec") orelse .null, "controllerName", "");
    if (!std.mem.eql(u8, controller_name, "seimbang.io/gateway-controller")) return error.GatewayClassNotOwned;

    var listeners: std.ArrayList(Listener) = .empty;
    var routes: std.ArrayList(Route) = .empty;
    var groups: std.ArrayList(Group) = .empty;
    var conflicts: std.ArrayList(Conflict) = .empty;
    defer conflicts.deinit(allocator);
    defer {
        for (groups.items) |group| {
            allocator.free(group.name);
            for (group.endpoints) |endpoint| allocator.free(endpoint);
            allocator.free(group.endpoints);
        }
        for (routes.items) |route| {
            allocator.free(route.backends);
            if (route.header_matches.len != 0) allocator.free(route.header_matches);
        }
        for (listeners.items) |listener| {
            allocator.free(listener.name);
            allocator.free(listener.address);
            freeCertificates(allocator, listener.certificates);
        }
        listeners.deinit(allocator);
        routes.deinit(allocator);
        groups.deinit(allocator);
    }
    const gateways = array(refs, parsed.value, "gateways");
    const http_routes = array(refs, parsed.value, "http_routes");
    const grpc_routes = array(refs, parsed.value, "grpc_routes");
    const services = array(refs, parsed.value, "services");
    const slices = array(refs, parsed.value, "endpoint_slices");
    const namespaces = array(refs, parsed.value, "namespaces");
    const reference_grants = array(refs, parsed.value, "reference_grants");
    const secrets = array(refs, parsed.value, "secrets");
    const address_pool_value = try std.json.parseFromSlice(std.json.Value, allocator, refs.str(parsed.value, "gateway_addresses_json", "[]"), .{});
    defer address_pool_value.deinit();
    const address_pool = if (address_pool_value.value == .array) address_pool_value.value.array.items else &.{};
    for (array(refs, parsed.value, "fallback_listeners")) |fallback| {
        const name = refs.str(fallback, "name", "");
        const address = refs.str(fallback, "address", "");
        if (name.len == 0 or address.len == 0) continue;
        const tls_value = refs.get(fallback, "tls") orelse .null;
        try listeners.append(allocator, .{
            .name = try allocator.dupe(u8, name),
            .address = try allocator.dupe(u8, address),
            .tls = tls_value == .bool and tls_value.bool,
            .h2c = if (refs.get(fallback, "h2c")) |value| value == .bool and value.bool else false,
        });
    }
    for (gateways) |gateway| {
        const meta = refs.get(gateway, "metadata") orelse continue;
        const gateway_name = refs.str(meta, "name", "");
        const gateway_ns = refs.str(meta, "namespace", "default");
        const spec = refs.get(gateway, "spec") orelse continue;
        if (!std.mem.eql(u8, refs.str(spec, "gatewayClassName", ""), refs.str(refs.get(gateway_class, "metadata") orelse .null, "name", ""))) continue;
        const gateway_address = gatewayAddressValue(gateway, gateways, refs.str(refs.get(gateway_class, "metadata") orelse .null, "name", ""), address_pool);
        const gateway_host = if (address_pool.len > 1 and gateway_address != null and gateway_address.? == .object)
            refs.str(gateway_address.?, "value", "")
        else
            "";
        const gw_listeners = array(refs, spec, "listeners");
        for (gw_listeners) |gw_listener| {
            const protocol = refs.str(gw_listener, "protocol", "");
            const https = std.mem.eql(u8, protocol, "HTTPS");
            if (!https and !std.mem.eql(u8, protocol, "HTTP")) continue;
            const listener_name = refs.str(gw_listener, "name", "");
            const port = refs.integer(gw_listener, "port", 0);
            if (listener_name.len == 0 or port < 1 or port > 65535) continue;
            var certificates: std.ArrayList(Certificate) = .empty;
            defer {
                freeCertificateItems(allocator, certificates.items);
                certificates.deinit(allocator);
            }
            if (https) {
                try addGatewayCertificates(allocator, refs, secrets, reference_grants, gateway_ns, gw_listener, &certificates);
                if (certificates.items.len == 0) continue;
            }
            const name = try std.fmt.allocPrint(allocator, "{s}-{s}", .{ gateway_name, listener_name });
            const bind_port = if (https and port == 443) 8443 else if (!https and port == 80) 8080 else port;
            const address = try std.fmt.allocPrint(allocator, "0.0.0.0:{d}", .{bind_port});
            var selected_name: []const u8 = undefined;
            var existing_index: ?usize = null;
            for (listeners.items, 0..) |existing, index| {
                if (!std.mem.eql(u8, existing.address, address)) continue;
                if (existing.tls != https) return error.GatewayListenerPortConflict;
                existing_index = index;
                break;
            }
            if (existing_index) |index| {
                selected_name = listeners.items[index].name;
                listeners.items[index].h2c = listeners.items[index].h2c or !https;
                try mergeCertificates(allocator, &listeners.items[index], certificates.items);
                allocator.free(address);
                allocator.free(name);
            } else {
                const certificate_slice = try certificates.toOwnedSlice(allocator);
                listeners.append(allocator, .{ .name = name, .address = address, .tls = https, .h2c = !https, .certificates = certificate_slice }) catch |err| {
                    allocator.free(name);
                    allocator.free(address);
                    freeCertificates(allocator, certificate_slice);
                    return err;
                };
                selected_name = name;
            }
            const listener_host = refs.str(gw_listener, "hostname", "*");

            try compileRouteSet(allocator, refs, http_routes, gateways, false, gw_listener, services, slices, reference_grants, namespaces, &groups, &routes, &conflicts, selected_name, listener_host, gateway_host, gateway_ns, gateway_name, listener_name, refs.str(refs.get(gateway_class, "metadata") orelse .null, "name", ""));
            try compileRouteSet(allocator, refs, grpc_routes, gateways, true, gw_listener, services, slices, reference_grants, namespaces, &groups, &routes, &conflicts, selected_name, listener_host, gateway_host, gateway_ns, gateway_name, listener_name, refs.str(refs.get(gateway_class, "metadata") orelse .null, "name", ""));
        }
    }
    if (listeners.items.len == 0) return error.NoSupportedGatewayListener;
    const listener_slice = try listeners.toOwnedSlice(allocator);
    defer {
        for (listener_slice) |listener| {
            allocator.free(listener.name);
            allocator.free(listener.address);
            freeCertificates(allocator, listener.certificates);
        }
        allocator.free(listener_slice);
    }
    const route_slice = try routes.toOwnedSlice(allocator);
    defer {
        for (route_slice) |route| {
            allocator.free(route.backends);
            if (route.header_matches.len != 0) allocator.free(route.header_matches);
        }
        allocator.free(route_slice);
    }
    const group_slice = try groups.toOwnedSlice(allocator);
    defer {
        for (group_slice) |group| {
            allocator.free(group.name);
            for (group.endpoints) |endpoint| allocator.free(endpoint);
            allocator.free(group.endpoints);
        }
        allocator.free(group_slice);
    }
    return std.json.Stringify.valueAlloc(allocator, Snapshot{
        .listeners = listener_slice,
        .routes = route_slice,
        .backend_groups = group_slice,
        .conflicts = conflicts.items,
        .control = if (refs.str(parsed.value, "control_socket", "").len != 0) .{ .socket = refs.str(parsed.value, "control_socket", "") } else null,
        .admin = if (refs.str(parsed.value, "admin_address", "").len != 0) .{ .address = refs.str(parsed.value, "admin_address", "") } else null,
        .probe = if (refs.str(parsed.value, "probe_address", "").len != 0) .{ .address = refs.str(parsed.value, "probe_address", "") } else null,
    }, .{});
}

fn array(refs: Refs, value: std.json.Value, key: []const u8) []const std.json.Value {
    const found = refs.get(value, key) orelse return &.{};
    return if (found == .array) found.array.items else &.{};
}
fn stringAt(values: []const std.json.Value, index: usize, fallback: []const u8) []const u8 {
    if (index >= values.len or values[index] != .string) return fallback;
    return values[index].string;
}

pub fn gatewayAddressValue(gateway: std.json.Value, gateways: []const std.json.Value, gateway_class: []const u8, address_pool: []const std.json.Value) ?std.json.Value {
    const spec = valueField(gateway, "spec");
    const requested = valueArray(spec, "addresses");
    if (requested.len != 0) return requested[0];
    const status = valueField(gateway, "status");
    const existing = valueArray(status, "addresses");
    if (address_pool.len == 0) return if (existing.len == 0) null else existing[0];

    const metadata = valueField(gateway, "metadata");
    const namespace = valueString(metadata, "namespace", "default");
    const name = valueString(metadata, "name", "");
    var index: usize = 0;
    for (gateways) |candidate| {
        const candidate_spec = valueField(candidate, "spec");
        if (!std.mem.eql(u8, valueString(candidate_spec, "gatewayClassName", ""), gateway_class)) continue;
        if (valueArray(candidate_spec, "addresses").len != 0) continue;
        const candidate_metadata = valueField(candidate, "metadata");
        const candidate_namespace = valueString(candidate_metadata, "namespace", "default");
        const candidate_name = valueString(candidate_metadata, "name", "");
        if (std.mem.eql(u8, candidate_namespace, namespace) and std.mem.eql(u8, candidate_name, name)) {
            const selected = address_pool[index % address_pool.len];
            if (existing.len != 0 and std.mem.eql(u8, valueString(existing[0], "value", ""), valueString(selected, "value", ""))) return existing[0];
            return selected;
        }
        if (std.mem.lessThan(u8, candidate_namespace, namespace) or
            (std.mem.eql(u8, candidate_namespace, namespace) and std.mem.lessThan(u8, candidate_name, name))) index += 1;
    }
    return null;
}

fn valueField(value: std.json.Value, key: []const u8) std.json.Value {
    if (value != .object) return .null;
    return value.object.get(key) orelse .null;
}

fn valueString(value: std.json.Value, key: []const u8, fallback: []const u8) []const u8 {
    const field = valueField(value, key);
    return if (field == .string) field.string else fallback;
}

fn valueArray(value: std.json.Value, key: []const u8) []const std.json.Value {
    const field = valueField(value, key);
    return if (field == .array) field.array.items else &.{};
}

fn compileRouteSet(
    allocator: A,
    refs: Refs,
    route_objects: []const std.json.Value,
    gateways: []const std.json.Value,
    grpc: bool,
    listener: std.json.Value,
    services: []const std.json.Value,
    slices: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    groups: *std.ArrayList(Group),
    output: *std.ArrayList(Route),
    conflicts: *std.ArrayList(Conflict),
    listener_name: []const u8,
    listener_host: []const u8,
    gateway_host: []const u8,
    gateway_ns: []const u8,
    gateway_name: []const u8,
    section_name: []const u8,
    gateway_class: []const u8,
) !void {
    const route_kind = if (grpc) "GRPCRoute" else "HTTPRoute";
    const ordered_routes = try allocator.dupe(std.json.Value, route_objects);
    defer allocator.free(ordered_routes);
    std.mem.sort(std.json.Value, ordered_routes, {}, routePrecedes);
    var sources: std.ArrayList(RouteSource) = .empty;
    defer sources.deinit(allocator);
    for (ordered_routes) |route_obj| {
        const metadata = refs.get(route_obj, "metadata") orelse continue;
        const route_ns = refs.str(metadata, "namespace", "default");
        const route_name = refs.str(metadata, "name", "");
        const source = RouteSource{ .kind = route_kind, .namespace = route_ns, .name = route_name };
        const spec = refs.get(route_obj, "spec") orelse continue;
        if (!attached(refs, spec, route_ns, gateway_ns, gateway_name, section_name, listener, route_kind, namespaces)) continue;
        const hostnames = array(refs, spec, "hostnames");
        const gateway_host_selected = hostnames.len == 0 and std.mem.eql(u8, listener_host, "*") and gateway_host.len != 0 and
            hasSharedGatewayRoute(refs, route_obj, spec, route_objects, gateways, grpc, route_ns, gateway_ns, gateway_name, listener, gateway_class, namespaces, route_kind);
        const hostname_count = if (hostnames.len == 0) 1 else hostnames.len;
        for (0..hostname_count) |hostname_index| {
            const route_hostname = if (gateway_host_selected)
                gateway_host
            else if (hostnames.len == 0)
                "*"
            else
                stringAt(hostnames, hostname_index, "*");
            const host = intersectHost(listener_host, route_hostname) orelse continue;
            for (array(refs, spec, "rules")) |rule| {
                const filters = compileHeaderModifiers(refs, array(refs, rule, "filters")) orelse continue;
                if (grpc and (filters.request != null or filters.response != null or filters.redirect != null)) continue;
                const backend_refs = array(refs, rule, "backendRefs");
                const backends = try compileBackends(allocator, refs, backend_refs, grpc, route_kind, route_ns, services, slices, grants, groups);
                defer allocator.free(backends);
                const matches = array(refs, rule, "matches");
                if (matches.len == 0) {
                    try appendRouteUnique(allocator, output, groups, conflicts, &sources, source, .{ .listener = listener_name, .host = host, .path_prefix = "/", .grpc_route = grpc, .request_header_modifier = filters.request, .response_header_modifier = filters.response, .redirect = filters.redirect, .backends = try allocator.dupe(Backend, backends) });
                    continue;
                }
                for (matches) |match| {
                    if (grpc) {
                        if (!hasOnlyFields(match, &.{ "method", "headers" })) continue;
                        const header_matches = try compileHeaderMatches(allocator, refs, match) orelse continue;
                        var header_matches_owned = header_matches.len != 0;
                        errdefer if (header_matches_owned) allocator.free(header_matches);
                        const method = refs.get(match, "method") orelse .null;
                        const service = refs.str(method, "service", "");
                        const method_name = refs.str(method, "method", "");
                        const candidate = Route{
                            .listener = listener_name,
                            .host = host,
                            .path_prefix = "/",
                            .grpc_route = true,
                            .grpc_service = if (service.len == 0) null else service,
                            .grpc_method = if (method_name.len == 0) null else method_name,
                            .header_matches = header_matches,
                            .request_header_modifier = filters.request,
                            .response_header_modifier = filters.response,
                            .redirect = filters.redirect,
                            .backends = try allocator.dupe(Backend, backends),
                        };
                        header_matches_owned = false;
                        try appendRouteUnique(allocator, output, groups, conflicts, &sources, source, candidate);
                        continue;
                    }
                    if (!hasOnlyFields(match, &.{ "path", "headers" })) continue;
                    const header_matches = try compileHeaderMatches(allocator, refs, match) orelse continue;
                    var header_matches_owned = header_matches.len != 0;
                    errdefer if (header_matches_owned) allocator.free(header_matches);
                    const path = refs.get(match, "path") orelse .null;
                    const kind = refs.str(path, "type", "PathPrefix");
                    const value = refs.str(path, "value", "/");
                    if (!std.mem.startsWith(u8, value, "/")) {
                        if (header_matches.len != 0) allocator.free(header_matches);
                        header_matches_owned = false;
                        continue;
                    }
                    if (std.mem.eql(u8, kind, "PathPrefix")) {
                        const candidate = Route{ .listener = listener_name, .host = host, .path_prefix = value, .header_matches = header_matches, .request_header_modifier = filters.request, .response_header_modifier = filters.response, .redirect = filters.redirect, .backends = try allocator.dupe(Backend, backends) };
                        header_matches_owned = false;
                        try appendRouteUnique(allocator, output, groups, conflicts, &sources, source, candidate);
                    } else if (std.mem.eql(u8, kind, "Exact")) {
                        const candidate = Route{ .listener = listener_name, .host = host, .path_exact = value, .header_matches = header_matches, .request_header_modifier = filters.request, .response_header_modifier = filters.response, .redirect = filters.redirect, .backends = try allocator.dupe(Backend, backends) };
                        header_matches_owned = false;
                        try appendRouteUnique(allocator, output, groups, conflicts, &sources, source, candidate);
                    } else if (header_matches.len != 0) {
                        allocator.free(header_matches);
                        header_matches_owned = false;
                    }
                }
            }
        }
    }
}

fn hasSharedGatewayRoute(
    refs: Refs,
    current_route: std.json.Value,
    current_spec: std.json.Value,
    route_objects: []const std.json.Value,
    gateways: []const std.json.Value,
    grpc: bool,
    current_route_ns: []const u8,
    current_gateway_ns: []const u8,
    current_gateway_name: []const u8,
    current_listener: std.json.Value,
    gateway_class: []const u8,
    namespaces: []const std.json.Value,
    route_kind: []const u8,
) bool {
    if (hasOtherGatewayParent(refs, current_spec, current_route_ns, current_gateway_ns, current_gateway_name, current_listener, gateways, gateway_class, namespaces, route_kind)) return true;
    const current_metadata = refs.get(current_route, "metadata") orelse .null;
    const current_name = refs.str(current_metadata, "name", "");
    for (route_objects) |candidate| {
        const metadata = refs.get(candidate, "metadata") orelse continue;
        if (std.mem.eql(u8, refs.str(metadata, "namespace", "default"), current_route_ns) and
            std.mem.eql(u8, refs.str(metadata, "name", ""), current_name)) continue;
        const spec = refs.get(candidate, "spec") orelse continue;
        if (array(refs, spec, "hostnames").len != 0 or !routeSpecsShareMatch(refs, current_spec, spec, grpc)) continue;
        const namespace = refs.str(metadata, "namespace", "default");
        if (hasOtherGatewayParent(refs, spec, namespace, current_gateway_ns, current_gateway_name, current_listener, gateways, gateway_class, namespaces, route_kind)) return true;
    }
    return false;
}

fn hasOtherGatewayParent(
    refs: Refs,
    route_spec: std.json.Value,
    route_ns: []const u8,
    current_gateway_ns: []const u8,
    current_gateway_name: []const u8,
    current_listener: std.json.Value,
    gateways: []const std.json.Value,
    gateway_class: []const u8,
    namespaces: []const std.json.Value,
    route_kind: []const u8,
) bool {
    const current_port = refs.integer(current_listener, "port", 0);
    const current_protocol = refs.str(current_listener, "protocol", "");
    for (array(refs, route_spec, "parentRefs")) |parent| {
        if (!std.mem.eql(u8, refs.str(parent, "group", "gateway.networking.k8s.io"), "gateway.networking.k8s.io") or
            !std.mem.eql(u8, refs.str(parent, "kind", "Gateway"), "Gateway")) continue;
        const target_name = refs.str(parent, "name", "");
        const target_ns = refs.str(parent, "namespace", route_ns);
        if (std.mem.eql(u8, target_ns, current_gateway_ns) and std.mem.eql(u8, target_name, current_gateway_name)) continue;
        const parent_section = refs.str(parent, "sectionName", "");
        for (gateways) |gateway| {
            const metadata = refs.get(gateway, "metadata") orelse continue;
            if (!std.mem.eql(u8, refs.str(metadata, "namespace", "default"), target_ns) or
                !std.mem.eql(u8, refs.str(metadata, "name", ""), target_name)) continue;
            const spec = refs.get(gateway, "spec") orelse continue;
            if (!std.mem.eql(u8, refs.str(spec, "gatewayClassName", ""), gateway_class)) continue;
            for (array(refs, spec, "listeners")) |listener| {
                if (refs.integer(listener, "port", 0) != current_port or
                    !std.mem.eql(u8, refs.str(listener, "protocol", ""), current_protocol)) continue;
                if (parent_section.len != 0 and !std.mem.eql(u8, refs.str(listener, "name", ""), parent_section)) continue;
                if (attached(refs, route_spec, route_ns, target_ns, target_name, parent_section, listener, route_kind, namespaces)) return true;
            }
        }
    }
    return false;
}

fn routeSpecsShareMatch(refs: Refs, left: std.json.Value, right: std.json.Value, grpc: bool) bool {
    const left_rules = array(refs, left, "rules");
    const right_rules = array(refs, right, "rules");
    for (left_rules) |left_rule| for (right_rules) |right_rule| {
        const left_matches = array(refs, left_rule, "matches");
        const right_matches = array(refs, right_rule, "matches");
        if (left_matches.len == 0 or right_matches.len == 0) {
            if (left_matches.len == right_matches.len) return true;
            continue;
        }
        for (left_matches) |left_match| for (right_matches) |right_match| {
            if (routeMatchesEqual(refs, left_match, right_match, grpc)) return true;
        };
    };
    return false;
}

fn routeMatchesEqual(refs: Refs, left: std.json.Value, right: std.json.Value, grpc: bool) bool {
    const left_headers = array(refs, left, "headers");
    const right_headers = array(refs, right, "headers");
    if (left_headers.len != right_headers.len) return false;
    for (left_headers, right_headers) |a, b| {
        if (!std.ascii.eqlIgnoreCase(refs.str(a, "name", ""), refs.str(b, "name", "")) or
            !std.mem.eql(u8, refs.str(a, "value", ""), refs.str(b, "value", "")) or
            !std.mem.eql(u8, refs.str(a, "type", "Exact"), refs.str(b, "type", "Exact"))) return false;
    }
    if (grpc) {
        const left_method = refs.get(left, "method") orelse .null;
        const right_method = refs.get(right, "method") orelse .null;
        return std.mem.eql(u8, refs.str(left_method, "service", ""), refs.str(right_method, "service", "")) and
            std.mem.eql(u8, refs.str(left_method, "method", ""), refs.str(right_method, "method", ""));
    }
    const left_path = refs.get(left, "path") orelse .null;
    const right_path = refs.get(right, "path") orelse .null;
    return std.mem.eql(u8, refs.str(left_path, "type", "PathPrefix"), refs.str(right_path, "type", "PathPrefix")) and
        std.mem.eql(u8, refs.str(left_path, "value", "/"), refs.str(right_path, "value", "/"));
}

fn routePrecedes(_: void, left: std.json.Value, right: std.json.Value) bool {
    const left_metadata = valueField(left, "metadata");
    const right_metadata = valueField(right, "metadata");
    const left_created = valueString(left_metadata, "creationTimestamp", "");
    const right_created = valueString(right_metadata, "creationTimestamp", "");
    if (!std.mem.eql(u8, left_created, right_created)) return std.mem.lessThan(u8, left_created, right_created);
    const left_namespace = valueString(left_metadata, "namespace", "default");
    const right_namespace = valueString(right_metadata, "namespace", "default");
    if (!std.mem.eql(u8, left_namespace, right_namespace)) return std.mem.lessThan(u8, left_namespace, right_namespace);
    return std.mem.lessThan(u8, valueString(left_metadata, "name", ""), valueString(right_metadata, "name", ""));
}

fn appendRouteUnique(
    allocator: A,
    output: *std.ArrayList(Route),
    groups: *std.ArrayList(Group),
    conflicts: *std.ArrayList(Conflict),
    sources: *std.ArrayList(RouteSource),
    source: RouteSource,
    candidate: Route,
) !void {
    errdefer {
        allocator.free(candidate.backends);
        if (candidate.header_matches.len != 0) allocator.free(candidate.header_matches);
    }
    for (output.items, 0..) |existing, index| {
        if (!sameRouteMatch(existing, candidate)) continue;
        var same_backends = existing.backends.len == candidate.backends.len;
        if (same_backends) for (existing.backends, candidate.backends) |left, right| {
            if (!std.mem.eql(u8, left.group, right.group) or left.weight != right.weight) same_backends = false;
        };
        if (!same_backends) {
            // Equal matches keep the older route; surface the shadowed route to controller status.
            const winner = sources.items[index];
            try conflicts.append(allocator, .{
                .route_kind = source.kind,
                .namespace = source.namespace,
                .name = source.name,
                .winner_kind = winner.kind,
                .winner_namespace = winner.namespace,
                .winner_name = winner.name,
            });
        }
        allocator.free(candidate.backends);
        if (candidate.header_matches.len != 0) allocator.free(candidate.header_matches);
        if (!same_backends) pruneUnusedGroups(allocator, groups, output.items);
        return;
    }
    try output.ensureUnusedCapacity(allocator, 1);
    try sources.ensureUnusedCapacity(allocator, 1);
    output.appendAssumeCapacity(candidate);
    sources.appendAssumeCapacity(source);
}

fn pruneUnusedGroups(allocator: A, groups: *std.ArrayList(Group), routes: []const Route) void {
    var index: usize = 0;
    while (index < groups.items.len) {
        const group = groups.items[index];
        var used = false;
        for (routes) |route| for (route.backends) |backend| if (std.mem.eql(u8, backend.group, group.name)) {
            used = true;
            break;
        };
        if (used) {
            index += 1;
            continue;
        }
        allocator.free(group.name);
        for (group.endpoints) |endpoint| allocator.free(endpoint);
        allocator.free(group.endpoints);
        _ = groups.swapRemove(index);
    }
}

const HeaderModifiers = struct {
    request: ?std.json.Value = null,
    response: ?std.json.Value = null,
    redirect: ?config.Redirect = null,
};

fn compileHeaderMatches(allocator: A, refs: Refs, match: std.json.Value) !?[]config.HeaderMatch {
    const raw = array(refs, match, "headers");
    if (raw.len == 0) return &.{};
    if (!headerMatchesSupported(refs, match)) return null;
    const output = try allocator.alloc(config.HeaderMatch, raw.len);
    for (raw, 0..) |header, i| {
        output[i] = .{ .name = refs.str(header, "name", ""), .value = refs.str(header, "value", "") };
    }
    return output;
}

fn headerMatchesSupported(refs: Refs, match: std.json.Value) bool {
    for (array(refs, match, "headers")) |header| {
        if (!std.mem.eql(u8, refs.str(header, "type", "Exact"), "Exact") or
            !config.validHeaderName(refs.str(header, "name", "")) or
            !config.validHeaderValue(refs.str(header, "value", ""))) return false;
    }
    return true;
}

fn compileHeaderModifiers(refs: Refs, filters: []const std.json.Value) ?HeaderModifiers {
    var output: HeaderModifiers = .{};
    for (filters) |filter| {
        const kind = refs.str(filter, "type", "");
        if (std.mem.eql(u8, kind, "RequestHeaderModifier")) {
            if (output.request != null) return null;
            const value = refs.get(filter, "requestHeaderModifier") orelse return null;
            if (value != .object) return null;
            output.request = value;
        } else if (std.mem.eql(u8, kind, "ResponseHeaderModifier")) {
            if (output.response != null) return null;
            const value = refs.get(filter, "responseHeaderModifier") orelse return null;
            if (value != .object) return null;
            output.response = value;
        } else if (std.mem.eql(u8, kind, "RequestRedirect")) {
            if (output.redirect != null) return null;
            const value = refs.get(filter, "requestRedirect") orelse return null;
            if (value != .object or refs.get(value, "scheme") != null or refs.get(value, "port") != null or refs.get(value, "path") != null) return null;
            const hostname = refs.str(value, "hostname", "");
            if (hostname.len == 0 or !config.validHost(hostname) or std.mem.indexOfScalar(u8, hostname, '*') != null) return null;
            const status = refs.integer(value, "statusCode", 302);
            if (status != 301 and status != 302 and status != 303 and status != 307 and status != 308) return null;
            output.redirect = .{ .hostname = hostname, .status_code = @intCast(status) };
        } else {
            return null;
        }
    }
    return output;
}

fn sameRouteMatch(left: Route, right: Route) bool {
    return std.ascii.eqlIgnoreCase(left.listener, right.listener) and
        std.ascii.eqlIgnoreCase(left.host, right.host) and
        optionalStringEqual(left.path_prefix, right.path_prefix) and
        optionalStringEqual(left.path_exact, right.path_exact) and
        left.grpc_route == right.grpc_route and
        optionalStringEqual(left.grpc_service, right.grpc_service) and
        optionalStringEqual(left.grpc_method, right.grpc_method) and
        headerMatchesEqual(left.header_matches, right.header_matches) and
        optionalJsonEqual(left.request_header_modifier, right.request_header_modifier) and
        optionalJsonEqual(left.response_header_modifier, right.response_header_modifier) and
        std.meta.eql(left.redirect, right.redirect);
}

fn headerMatchesEqual(left: []const config.HeaderMatch, right: []const config.HeaderMatch) bool {
    if (left.len != right.len) return false;
    for (left, right) |a, b| {
        if (!std.mem.eql(u8, a.name, b.name) or !std.mem.eql(u8, a.value, b.value)) return false;
    }
    return true;
}

fn optionalJsonEqual(left: ?std.json.Value, right: ?std.json.Value) bool {
    if (left) |value| return if (right) |other| std.meta.eql(value, other) else false;
    return right == null;
}

fn optionalStringEqual(left: ?[]const u8, right: ?[]const u8) bool {
    if (left) |value| return if (right) |other| std.mem.eql(u8, value, other) else false;
    return right == null;
}

fn hasOnlyFields(value: std.json.Value, allowed: []const []const u8) bool {
    if (value != .object) return false;
    var iterator = value.object.iterator();
    while (iterator.next()) |entry| {
        var found = false;
        for (allowed) |name| if (std.mem.eql(u8, entry.key_ptr.*, name)) {
            found = true;
            break;
        };
        if (!found) return false;
    }
    return true;
}

fn intersectHost(listener: []const u8, route: []const u8) ?[]const u8 {
    if (std.ascii.eqlIgnoreCase(listener, "*")) return route;
    if (std.ascii.eqlIgnoreCase(route, "*")) return listener;
    if (std.ascii.eqlIgnoreCase(listener, route)) return listener;
    if (std.mem.startsWith(u8, listener, "*.")) {
        if (wildcardMatches(listener, route)) return route;
    }
    if (std.mem.startsWith(u8, route, "*.")) {
        if (wildcardMatches(route, listener)) return listener;
    }
    return null;
}

fn wildcardMatches(wildcard: []const u8, hostname: []const u8) bool {
    if (!std.mem.startsWith(u8, wildcard, "*.")) return false;
    const suffix = wildcard[1..];
    return hostname.len > suffix.len and std.ascii.endsWithIgnoreCase(hostname, suffix);
}

test "Gateway listener hostname intersection honors exact and wildcard hosts" {
    try std.testing.expectEqualStrings("api.example.test", intersectHost("*.example.test", "api.example.test").?);
    try std.testing.expectEqualStrings("foo.bar.example.test", intersectHost("*.example.test", "foo.bar.example.test").?);
    try std.testing.expectEqualStrings("api.example.test", intersectHost("api.example.test", "*.example.test").?);
    try std.testing.expect(intersectHost("api.example.test", "other.example.test") == null);
    try std.testing.expectEqualStrings("deep.api.example.test", intersectHost("*.example.test", "deep.api.example.test").?);
}

test "Gateway route attachment defaults to same namespace" {
    const source = "{\"parentRefs\":[{\"name\":\"gateway\",\"namespace\":\"edge\"}]}";
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, source, .{});
    defer parsed.deinit();
    const refs = Refs{ .root = parsed.value, .alloc = std.testing.allocator };
    try std.testing.expect(!attached(refs, parsed.value, "apps", "edge", "gateway", "web", .null, "HTTPRoute", &.{}));
}

test "Gateway namespace selector matches labels and set expressions" {
    const namespace_json = "{\"metadata\":{\"name\":\"apps\",\"labels\":{\"routing\":\"public\",\"region\":\"east\"}}}";
    const selector_json = "{\"matchLabels\":{\"routing\":\"public\"},\"matchExpressions\":[{\"key\":\"region\",\"operator\":\"In\",\"values\":[\"east\",\"west\"]},{\"key\":\"internal\",\"operator\":\"DoesNotExist\"}]}";
    const namespace = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, namespace_json, .{});
    defer namespace.deinit();
    const selector = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, selector_json, .{});
    defer selector.deinit();
    const refs = Refs{ .root = namespace.value, .alloc = std.testing.allocator };
    try std.testing.expect(namespaceMatches(refs, &.{namespace.value}, "apps", selector.value));
    try std.testing.expect(!namespaceMatches(refs, &.{namespace.value}, "edge", selector.value));
}

fn compileBackends(
    allocator: A,
    refs: Refs,
    backend_refs: []const std.json.Value,
    grpc: bool,
    route_kind: []const u8,
    route_ns: []const u8,
    services: []const std.json.Value,
    slices: []const std.json.Value,
    grants: []const std.json.Value,
    groups: *std.ArrayList(Group),
) ![]Backend {
    var output: std.ArrayList(Backend) = .empty;
    errdefer output.deinit(allocator);
    for (backend_refs) |backend_ref| {
        const service_name = refs.str(backend_ref, "name", "");
        const service_ns = refs.str(backend_ref, "namespace", route_ns);
        const requested_port = refs.integer(backend_ref, "port", 0);
        if (service_name.len == 0 or requested_port < 1 or requested_port > 65535) continue;
        if (!std.mem.eql(u8, refs.str(backend_ref, "kind", "Service"), "Service") or
            !std.mem.eql(u8, refs.str(backend_ref, "group", ""), "")) continue;
        if (!std.mem.eql(u8, service_ns, route_ns) and !referenceAllowed(
            refs,
            grants,
            "gateway.networking.k8s.io",
            route_kind,
            route_ns,
            "",
            "Service",
            service_ns,
            service_name,
        )) continue;
        const service = findService(refs, services, service_ns, service_name) orelse continue;
        const service_port_name = servicePortName(refs, service, requested_port) orelse continue;
        const suffix = if (grpc) "_grpc" else "";
        var group_name: []const u8 = try std.fmt.allocPrint(allocator, "{s}_{s}_{d}{s}", .{ service_ns, service_name, requested_port, suffix });
        const endpoint_list = try serviceEndpoints(allocator, refs, slices, service_ns, service_name, service_port_name);
        var found_group = false;
        for (groups.items) |existing| if (std.mem.eql(u8, existing.name, group_name)) {
            for (endpoint_list) |endpoint| allocator.free(endpoint);
            allocator.free(endpoint_list);
            allocator.free(group_name);
            group_name = existing.name;
            found_group = true;
            break;
        };
        if (!found_group) try groups.append(allocator, .{ .name = group_name, .protocol = if (grpc) "h2c" else "http1", .endpoints = endpoint_list });
        const raw_weight = refs.integer(backend_ref, "weight", 1);
        if (raw_weight < 0 or raw_weight > std.math.maxInt(u32)) continue;
        try output.append(allocator, .{ .group = group_name, .weight = @intCast(raw_weight) });
    }
    return output.toOwnedSlice(allocator);
}

fn attached(
    refs: Refs,
    spec: std.json.Value,
    route_ns: []const u8,
    gateway_ns: []const u8,
    name: []const u8,
    section: []const u8,
    listener: std.json.Value,
    route_kind: []const u8,
    namespace_objects: []const std.json.Value,
) bool {
    if (!allowedByListener(refs, route_ns, gateway_ns, listener, route_kind, namespace_objects)) return false;
    for (array(refs, spec, "parentRefs")) |parent| {
        if (!std.mem.eql(u8, refs.str(parent, "name", ""), name)) continue;
        if (!std.mem.eql(u8, refs.str(parent, "namespace", route_ns), gateway_ns)) continue;
        if (!std.mem.eql(u8, refs.str(parent, "group", "gateway.networking.k8s.io"), "gateway.networking.k8s.io") or
            !std.mem.eql(u8, refs.str(parent, "kind", "Gateway"), "Gateway")) continue;
        const section_name = refs.str(parent, "sectionName", "");
        if (section_name.len == 0 or std.mem.eql(u8, section_name, section)) return true;
    }
    return false;
}

fn allowedByListener(
    refs: Refs,
    route_ns: []const u8,
    gateway_ns: []const u8,
    listener: std.json.Value,
    route_kind: []const u8,
    namespace_objects: []const std.json.Value,
) bool {
    const allowed_routes = refs.get(listener, "allowedRoutes") orelse .null;
    const namespaces = refs.get(allowed_routes, "namespaces") orelse .null;
    const from = refs.str(namespaces, "from", "Same");
    if (std.mem.eql(u8, from, "Same")) {
        if (!std.mem.eql(u8, route_ns, gateway_ns)) return false;
    } else if (std.mem.eql(u8, from, "Selector")) {
        if (!namespaceMatches(refs, namespace_objects, route_ns, refs.get(namespaces, "selector") orelse .null)) return false;
    } else if (!std.mem.eql(u8, from, "All")) return false;
    const kinds = array(refs, allowed_routes, "kinds");
    if (kinds.len != 0) {
        var kind_allowed = false;
        for (kinds) |kind| {
            if (std.mem.eql(u8, refs.str(kind, "group", "gateway.networking.k8s.io"), "gateway.networking.k8s.io") and
                std.mem.eql(u8, refs.str(kind, "kind", ""), route_kind)) kind_allowed = true;
        }
        if (!kind_allowed) return false;
    }
    return true;
}

fn namespaceMatches(refs: Refs, namespaces: []const std.json.Value, name: []const u8, selector: std.json.Value) bool {
    var labels: std.json.Value = .null;
    for (namespaces) |namespace| {
        const metadata = refs.get(namespace, "metadata") orelse continue;
        if (!std.mem.eql(u8, refs.str(metadata, "name", ""), name)) continue;
        labels = refs.get(metadata, "labels") orelse .null;
        break;
    }
    if (labels != .object) return false;

    const match_labels = refs.get(selector, "matchLabels") orelse .null;
    if (match_labels == .object) {
        var iterator = match_labels.object.iterator();
        while (iterator.next()) |entry| {
            const actual = labels.object.get(entry.key_ptr.*) orelse return false;
            if (actual != .string or entry.value_ptr.* != .string or !std.mem.eql(u8, actual.string, entry.value_ptr.string)) return false;
        }
    }
    for (array(refs, selector, "matchExpressions")) |requirement| {
        const key = refs.str(requirement, "key", "");
        const operator = refs.str(requirement, "operator", "");
        const actual = labels.object.get(key);
        const values = array(refs, requirement, "values");
        if (std.mem.eql(u8, operator, "In") or std.mem.eql(u8, operator, "NotIn")) {
            if (values.len == 0) return false;
            var found = false;
            if (actual) |value| {
                if (value == .string) for (values) |candidate| {
                    if (candidate == .string and std.mem.eql(u8, value.string, candidate.string)) {
                        found = true;
                        break;
                    }
                };
            }
            if (std.mem.eql(u8, operator, "In")) {
                if (!found) return false;
            } else if (found) return false;
        } else if (std.mem.eql(u8, operator, "Exists")) {
            if (actual == null or values.len != 0) return false;
        } else if (std.mem.eql(u8, operator, "DoesNotExist")) {
            if (actual != null or values.len != 0) return false;
        } else return false;
    }
    return true;
}

pub fn assessParent(
    route: std.json.Value,
    parent: std.json.Value,
    gateway_class_name: []const u8,
    gateways: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    route_kind: []const u8,
) RouteAssessment {
    return assessParentInternal(route, parent, gateway_class_name, gateways, services, grants, namespaces, route_kind, null);
}

pub fn assessParentForListener(
    route: std.json.Value,
    parent: std.json.Value,
    gateway_class_name: []const u8,
    gateways: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    route_kind: []const u8,
    listener_name: []const u8,
) RouteAssessment {
    return assessParentInternal(route, parent, gateway_class_name, gateways, services, grants, namespaces, route_kind, listener_name);
}

fn assessParentInternal(
    route: std.json.Value,
    parent: std.json.Value,
    gateway_class_name: []const u8,
    gateways: []const std.json.Value,
    services: []const std.json.Value,
    grants: []const std.json.Value,
    namespaces: []const std.json.Value,
    route_kind: []const u8,
    listener_override: ?[]const u8,
) RouteAssessment {
    const refs = Refs{ .root = route, .alloc = std.heap.page_allocator };
    const metadata = refs.get(route, "metadata") orelse .null;
    const route_ns = refs.str(metadata, "namespace", "default");
    const spec = refs.get(route, "spec") orelse .null;
    const parent_name = refs.str(parent, "name", "");
    const parent_ns = refs.str(parent, "namespace", route_ns);
    const parent_kind = refs.str(parent, "kind", "Gateway");
    const parent_group = refs.str(parent, "group", "gateway.networking.k8s.io");
    const section = listener_override orelse refs.str(parent, "sectionName", "");
    var accepted = false;
    var unsupported = false;
    var hostname_mismatch = false;
    var disallowed_by_listener = false;
    if (std.mem.eql(u8, parent_kind, "Gateway") and std.mem.eql(u8, parent_group, "gateway.networking.k8s.io")) {
        for (gateways) |gateway| {
            const gateway_meta = refs.get(gateway, "metadata") orelse continue;
            const gateway_spec = refs.get(gateway, "spec") orelse continue;
            if (!std.mem.eql(u8, refs.str(gateway_meta, "name", ""), parent_name) or
                !std.mem.eql(u8, refs.str(gateway_meta, "namespace", "default"), parent_ns) or
                !std.mem.eql(u8, refs.str(gateway_spec, "gatewayClassName", ""), gateway_class_name)) continue;
            for (array(refs, gateway_spec, "listeners")) |listener| {
                if (section.len != 0 and !std.mem.eql(u8, refs.str(listener, "name", ""), section)) continue;
                if (!allowedByListener(refs, route_ns, parent_ns, listener, route_kind, namespaces)) {
                    disallowed_by_listener = true;
                    continue;
                }
                if (!attached(refs, spec, route_ns, parent_ns, parent_name, refs.str(listener, "name", ""), listener, route_kind, namespaces)) continue;
                if (!routeHostIntersects(refs, spec, listener)) {
                    hostname_mismatch = true;
                    continue;
                }
                if (!routeShapeSupported(refs, spec, route_kind)) {
                    unsupported = true;
                    continue;
                }
                accepted = true;
            }
        }
    }
    const resolution = resolveBackendRefs(refs, route, services, grants, route_kind);
    return .{
        .accepted = accepted,
        .resolved_refs = resolution.ok,
        .accepted_reason = if (accepted) "Accepted" else if (unsupported) "UnsupportedValue" else if (hostname_mismatch) "NoMatchingListenerHostname" else if (disallowed_by_listener) "NotAllowedByListeners" else "NoMatchingParent",
        .resolved_refs_reason = if (resolution.ok) "ResolvedRefs" else resolution.reason,
    };
}

fn routeHostIntersects(refs: Refs, spec: std.json.Value, listener: std.json.Value) bool {
    const route_hosts = array(refs, spec, "hostnames");
    const listener_host = refs.str(listener, "hostname", "*");
    if (route_hosts.len == 0) return intersectHost(listener_host, "*") != null;
    for (route_hosts) |host| if (host == .string and intersectHost(listener_host, host.string) != null) return true;
    return false;
}

fn routeShapeSupported(refs: Refs, spec: std.json.Value, route_kind: []const u8) bool {
    const rules = array(refs, spec, "rules");
    if (rules.len == 0) return false;
    for (rules) |rule| {
        const filters = compileHeaderModifiers(refs, array(refs, rule, "filters")) orelse return false;
        if (std.mem.eql(u8, route_kind, "GRPCRoute") and (filters.request != null or filters.response != null or filters.redirect != null)) return false;
        const matches = array(refs, rule, "matches");
        for (matches) |match| {
            if (std.mem.eql(u8, route_kind, "GRPCRoute")) {
                if (!hasOnlyFields(match, &.{ "method", "headers" }) or !headerMatchesSupported(refs, match)) return false;
                const method = refs.get(match, "method") orelse .null;
                const service = refs.str(method, "service", "");
                const rpc_method = refs.str(method, "method", "");
                if ((service.len != 0 and !validGrpcName(service, true)) or (rpc_method.len != 0 and !validGrpcName(rpc_method, false))) return false;
            } else {
                if (!hasOnlyFields(match, &.{ "path", "headers" })) return false;
                if (!headerMatchesSupported(refs, match)) return false;
                const path = refs.get(match, "path") orelse .null;
                const kind = refs.str(path, "type", "PathPrefix");
                const value = refs.str(path, "value", "/");
                if (!std.mem.startsWith(u8, value, "/") or
                    (!std.mem.eql(u8, kind, "Exact") and !std.mem.eql(u8, kind, "PathPrefix"))) return false;
            }
        }
    }
    return true;
}

fn validGrpcName(name: []const u8, allow_dots: bool) bool {
    if (name.len == 0 or name.len > 255) return false;
    var parts = std.mem.splitScalar(u8, name, '.');
    while (parts.next()) |part| {
        if (part.len == 0 or !(std.ascii.isAlphabetic(part[0]) or part[0] == '_')) return false;
        for (part[1..]) |byte| if (!(std.ascii.isAlphanumeric(byte) or byte == '_')) return false;
        if (!allow_dots and parts.index != null) return false;
    }
    return true;
}

const Resolution = struct { ok: bool, reason: []const u8 };

fn resolveBackendRefs(refs: Refs, route: std.json.Value, services: []const std.json.Value, grants: []const std.json.Value, route_kind: []const u8) Resolution {
    const route_ns = refs.str(refs.get(route, "metadata") orelse .null, "namespace", "default");
    const spec = refs.get(route, "spec") orelse .null;
    for (array(refs, spec, "rules")) |rule| {
        const backends = array(refs, rule, "backendRefs");
        if (backends.len == 0) continue;
        for (backends) |backend| {
            const service_name = refs.str(backend, "name", "");
            const backend_ns = refs.str(backend, "namespace", route_ns);
            const port = refs.integer(backend, "port", 0);
            if (!std.mem.eql(u8, refs.str(backend, "kind", "Service"), "Service") or !std.mem.eql(u8, refs.str(backend, "group", ""), "")) return .{ .ok = false, .reason = "InvalidKind" };
            if (service_name.len == 0) return .{ .ok = false, .reason = "BackendNotFound" };
            if (!std.mem.eql(u8, backend_ns, route_ns) and !referenceAllowed(refs, grants, "gateway.networking.k8s.io", route_kind, route_ns, "", "Service", backend_ns, service_name)) return .{ .ok = false, .reason = "RefNotPermitted" };
            const service = findService(refs, services, backend_ns, service_name) orelse return .{ .ok = false, .reason = "BackendNotFound" };
            if (port < 1 or port > 65535 or servicePortName(refs, service, port) == null) return .{ .ok = false, .reason = "PortNotFound" };
        }
    }
    return .{ .ok = true, .reason = "ResolvedRefs" };
}
fn findService(refs: Refs, services: []const std.json.Value, namespace: []const u8, name: []const u8) ?std.json.Value {
    for (services) |service| {
        const meta = refs.get(service, "metadata") orelse continue;
        if (std.mem.eql(u8, refs.str(meta, "name", ""), name) and std.mem.eql(u8, refs.str(meta, "namespace", "default"), namespace)) return service;
    }
    return null;
}
fn referenceAllowed(
    refs: Refs,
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
        const meta = refs.get(grant, "metadata") orelse continue;
        if (!std.mem.eql(u8, refs.str(meta, "namespace", ""), target_ns)) continue;
        const spec = refs.get(grant, "spec") orelse continue;
        var from_matches = false;
        for (array(refs, spec, "from")) |from| {
            if (std.mem.eql(u8, refs.str(from, "group", ""), source_group) and
                std.mem.eql(u8, refs.str(from, "kind", ""), source_kind) and
                std.mem.eql(u8, refs.str(from, "namespace", ""), source_ns)) from_matches = true;
        }
        if (!from_matches) continue;
        for (array(refs, spec, "to")) |to| {
            if (!std.mem.eql(u8, refs.str(to, "group", ""), target_group) or !std.mem.eql(u8, refs.str(to, "kind", ""), target_kind)) continue;
            const name = refs.str(to, "name", "");
            if (name.len == 0 or std.mem.eql(u8, name, target_name)) return true;
        }
    }
    return false;
}
fn addGatewayCertificates(
    allocator: A,
    refs: Refs,
    secrets: []const std.json.Value,
    grants: []const std.json.Value,
    gateway_ns: []const u8,
    listener: std.json.Value,
    output: *std.ArrayList(Certificate),
) !void {
    const tls = refs.get(listener, "tls") orelse return;
    const references = array(refs, tls, "certificateRefs");
    for (references) |reference| {
        const name = refs.str(reference, "name", "");
        const namespace = refs.str(reference, "namespace", gateway_ns);
        if (name.len == 0 or
            !std.mem.eql(u8, refs.str(reference, "kind", "Secret"), "Secret") or
            !std.mem.eql(u8, refs.str(reference, "group", ""), "")) continue;
        if (!std.mem.eql(u8, namespace, gateway_ns) and !referenceAllowed(
            refs,
            grants,
            "gateway.networking.k8s.io",
            "Gateway",
            gateway_ns,
            "",
            "Secret",
            namespace,
            name,
        )) continue;
        const secret = findSecret(refs, secrets, namespace, name) orelse continue;
        if (!std.mem.eql(u8, refs.str(secret, "type", ""), "kubernetes.io/tls")) continue;
        const data = refs.get(secret, "data") orelse continue;
        const cert = refs.str(data, "tls.crt", "");
        const key = refs.str(data, "tls.key", "");
        if (cert.len == 0 or key.len == 0) continue;
        appendCertificate(allocator, output, cert, key, refs.str(listener, "hostname", "")) catch |err| switch (err) {
            error.InvalidKubernetesTlsSecret => continue,
            else => return err,
        };
    }
}

fn findSecret(refs: Refs, secrets: []const std.json.Value, namespace: []const u8, name: []const u8) ?std.json.Value {
    for (secrets) |secret| {
        const metadata = refs.get(secret, "metadata") orelse continue;
        if (std.mem.eql(u8, refs.str(metadata, "namespace", "default"), namespace) and
            std.mem.eql(u8, refs.str(metadata, "name", ""), name)) return secret;
    }
    return null;
}

fn appendCertificate(allocator: A, output: *std.ArrayList(Certificate), cert_base64: []const u8, key_base64: []const u8, host: []const u8) !void {
    const cert = try decodeBase64(allocator, cert_base64);
    errdefer allocator.free(cert);
    const key = try decodeBase64(allocator, key_base64);
    errdefer {
        std.crypto.secureZero(u8, key);
        allocator.free(key);
    }
    if (!certificatePemValid(cert, key)) return error.InvalidKubernetesTlsSecret;
    const certificate_host = if (host.len == 0) null else try allocator.dupe(u8, host);
    errdefer if (certificate_host) |value| allocator.free(value);
    try output.append(allocator, .{
        .host = certificate_host,
        .cert_pem = cert,
        .key_pem = key,
    });
}

pub fn tlsPemMaterialValid(allocator: A, cert_base64: []const u8, key_base64: []const u8) !bool {
    if (cert_base64.len == 0 or key_base64.len == 0) return false;
    const cert = decodeBase64(allocator, cert_base64) catch |err| switch (err) {
        error.InvalidKubernetesTlsSecret => return false,
        else => return err,
    };
    defer allocator.free(cert);
    const key = decodeBase64(allocator, key_base64) catch |err| switch (err) {
        error.InvalidKubernetesTlsSecret => return false,
        else => return err,
    };
    defer {
        std.crypto.secureZero(u8, key);
        allocator.free(key);
    }
    return certificatePemValid(cert, key);
}

fn certificatePemValid(cert: []const u8, key: []const u8) bool {
    return pemBlockValid(cert, "-----BEGIN CERTIFICATE-----", "-----END CERTIFICATE-----") and
        (pemBlockValid(key, "-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----") or
        pemBlockValid(key, "-----BEGIN RSA PRIVATE KEY-----", "-----END RSA PRIVATE KEY-----") or
        pemBlockValid(key, "-----BEGIN EC PRIVATE KEY-----", "-----END EC PRIVATE KEY-----"));
}

fn pemBlockValid(pem: []const u8, begin: []const u8, end: []const u8) bool {
    const start = std.mem.indexOf(u8, pem, begin) orelse return false;
    const body_start = start + begin.len;
    const body_end = std.mem.indexOfPos(u8, pem, body_start, end) orelse return false;
    return std.mem.trim(u8, pem[body_start..body_end], "\r\n\t ").len != 0;
}

pub fn decodeBase64(allocator: A, encoded: []const u8) ![]u8 {
    const decoder = std.base64.standard.Decoder;
    const size = decoder.calcSizeForSlice(encoded) catch return error.InvalidKubernetesTlsSecret;
    const decoded = try allocator.alloc(u8, size);
    errdefer allocator.free(decoded);
    decoder.decode(decoded, encoded) catch return error.InvalidKubernetesTlsSecret;
    return decoded;
}

fn freeCertificates(allocator: A, certificates: []const Certificate) void {
    freeCertificateItems(allocator, certificates);
    if (certificates.len != 0) allocator.free(certificates);
}

fn freeCertificateItems(allocator: A, certificates: []const Certificate) void {
    for (certificates) |certificate| {
        allocator.free(certificate.cert_pem);
        std.crypto.secureZero(u8, certificate.key_pem);
        allocator.free(certificate.key_pem);
        if (certificate.host) |host| allocator.free(host);
    }
}

fn mergeCertificates(allocator: A, listener: *Listener, incoming: []const Certificate) !void {
    var merged: std.ArrayList(Certificate) = .empty;
    errdefer {
        for (merged.items) |certificate| {
            allocator.free(certificate.cert_pem);
            std.crypto.secureZero(u8, certificate.key_pem);
            allocator.free(certificate.key_pem);
            if (certificate.host) |host| allocator.free(host);
        }
        merged.deinit(allocator);
    }
    for (listener.certificates) |certificate| try appendCertificateCopy(allocator, &merged, certificate);
    for (incoming) |certificate| {
        var duplicate = false;
        for (merged.items) |existing| {
            const same_host = if (existing.host) |existing_host|
                if (certificate.host) |certificate_host| std.ascii.eqlIgnoreCase(existing_host, certificate_host) else false
            else
                certificate.host == null;
            if (same_host and (certificate.host == null or std.mem.eql(u8, existing.cert_pem, certificate.cert_pem))) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) try appendCertificateCopy(allocator, &merged, certificate);
    }
    for (merged.items, 0..) |certificate, index| {
        if (certificate.host == null and index != 0) {
            std.mem.swap(Certificate, &merged.items[0], &merged.items[index]);
            break;
        }
    }
    const old = listener.certificates;
    listener.certificates = try merged.toOwnedSlice(allocator);
    freeCertificates(allocator, old);
}

fn appendCertificateCopy(allocator: A, output: *std.ArrayList(Certificate), source: Certificate) !void {
    const cert_pem = try allocator.dupe(u8, source.cert_pem);
    errdefer allocator.free(cert_pem);
    const key_pem = try allocator.dupe(u8, source.key_pem);
    errdefer {
        std.crypto.secureZero(u8, key_pem);
        allocator.free(key_pem);
    }
    const host = if (source.host) |value| try allocator.dupe(u8, value) else null;
    errdefer if (host) |value| allocator.free(value);
    try output.append(allocator, .{ .host = host, .cert_pem = cert_pem, .key_pem = key_pem });
}

fn wipeSecretKey(secret: std.json.Value) void {
    if (secret != .object) return;
    const data = secret.object.get("data") orelse return;
    if (data != .object) return;
    if (data.object.get("tls.key")) |key| {
        if (key == .string) std.crypto.secureZero(u8, @constCast(key.string));
    }
}

fn servicePortName(refs: Refs, service: std.json.Value, port: i64) ?[]const u8 {
    const spec = refs.get(service, "spec") orelse return null;
    for (array(refs, spec, "ports")) |candidate| {
        if (refs.integer(candidate, "port", -1) != port) continue;
        return refs.str(candidate, "name", "");
    }
    return null;
}
fn serviceEndpoints(allocator: A, refs: Refs, slices: []const std.json.Value, namespace: []const u8, service: []const u8, port_name: []const u8) ![]const []const u8 {
    var endpoints: std.ArrayList([]const u8) = .empty;
    errdefer endpoints.deinit(allocator);
    for (slices) |slice| {
        const meta = refs.get(slice, "metadata") orelse continue;
        const labels = refs.get(meta, "labels") orelse continue;
        if (!std.mem.eql(u8, refs.str(labels, "kubernetes.io/service-name", ""), service) or !std.mem.eql(u8, refs.str(meta, "namespace", "default"), namespace)) continue;
        const ports = array(refs, slice, "ports");
        var slice_port: i64 = 0;
        var ambiguous = false;
        for (ports) |slice_entry| {
            if (port_name.len != 0 and !std.mem.eql(u8, refs.str(slice_entry, "name", ""), port_name)) continue;
            if (port_name.len == 0 and slice_port != 0) {
                ambiguous = true;
                break;
            }
            slice_port = refs.integer(slice_entry, "port", 0);
            if (port_name.len != 0) break;
        }
        if (ambiguous or slice_port < 1 or slice_port > 65535) continue;
        for (array(refs, slice, "endpoints")) |endpoint| {
            const conditions = refs.get(endpoint, "conditions") orelse .null;
            const ready: std.json.Value = refs.get(conditions, "ready") orelse .{ .bool = true };
            if (ready == .bool and !ready.bool) continue;
            const terminating: std.json.Value = refs.get(conditions, "terminating") orelse .{ .bool = false };
            if (terminating == .bool and terminating.bool) continue;
            const addresses = array(refs, endpoint, "addresses");
            for (addresses) |address| {
                if (address != .string) continue;
                const formatted = if (std.mem.indexOfScalar(u8, address.string, ':') != null)
                    try std.fmt.allocPrint(allocator, "[{s}]:{d}", .{ address.string, slice_port })
                else
                    try std.fmt.allocPrint(allocator, "{s}:{d}", .{ address.string, slice_port });
                try endpoints.append(allocator, formatted);
            }
        }
    }
    return endpoints.toOwnedSlice(allocator);
}
