//! Versioned JSON configuration: parsing, validation, and ownership.
const std = @import("std");

pub const Protocol = enum { http1, https, h2c, h2_tls };

pub const CertificateBinding = struct {
    host: ?[]const u8 = null,
    verify_hostname: bool = true,
    cert_file: ?[]const u8 = null,
    key_file: ?[]const u8 = null,
    cert_pem: ?[]const u8 = null,
    key_pem: ?[]u8 = null,
};

pub const Listener = struct {
    h2c: bool = false,
    tls: bool = false,
    name: []const u8,
    host: []const u8,
    port: u16,
    certificates: []const CertificateBinding = &.{},
};

pub const Endpoint = struct {
    host: []const u8,
    port: u16,
};

pub const Health = struct {
    path: []const u8 = "/",
    interval_ms: u32 = 0,
    grpc_service: []const u8 = "",
};

pub const BackendGroup = struct {
    name: []const u8,
    protocol: Protocol = .http1,
    endpoints: []const Endpoint,
    health: Health = .{},
    server_name: ?[]const u8 = null,
    ca_file: ?[]const u8 = null,
};

pub const WeightedGroup = struct {
    group: []const u8,
    group_index: usize,
    weight: u32,
};

pub const HeaderField = struct { name: []const u8, value: []const u8 };
pub const HeaderMatch = struct { name: []const u8, value: []const u8 };
pub const HeaderModifier = struct {
    add: []const HeaderField = &.{},
    set: []const HeaderField = &.{},
    remove: []const []const u8 = &.{},
};

pub const Redirect = struct {
    hostname: []const u8,
    status_code: u16 = 302,
};

pub const Route = struct {
    listener: []const u8,
    listener_index: usize,
    /// Lowercased, without a port. "*" matches every request host.
    host: []const u8,
    path_prefix: []const u8,
    path_exact: ?[]const u8 = null,
    grpc_route: bool = false,
    grpc_service: ?[]const u8 = null,
    grpc_method: ?[]const u8 = null,
    header_matches: []const HeaderMatch = &.{},
    request_header_modifier: ?HeaderModifier = null,
    response_header_modifier: ?HeaderModifier = null,
    redirect: ?Redirect = null,
    backends: []const WeightedGroup,
};

pub const Limits = struct {
    max_connections: u32 = 1024,
    max_upstream_per_group: u32 = 64,
    max_idle_per_endpoint: u32 = 8,
    header_timeout_ms: u32 = 10_000,
    connect_timeout_ms: u32 = 5_000,
    idle_timeout_ms: u32 = 30_000,
    stream_idle_timeout_ms: u32 = 60_000,
};

pub const Admin = struct {
    host: []const u8,
    port: u16,
};

pub const Probe = struct {
    host: []const u8,
    port: u16,
};

pub const Control = struct {
    /// `host:port` (loopback TCP) or a filesystem path (unix socket on POSIX).
    socket: []const u8,
};

pub const Config = struct {
    arena: std.heap.ArenaAllocator,
    schema_version: u32,
    source_hash: u64,
    listeners: []Listener,
    routes: []Route,
    groups: []BackendGroup,
    limits: Limits,
    admin: ?Admin,
    probe: ?Probe,
    control: ?Control,
    workers: u32,
    workers_explicit: bool = false,

    pub fn deinit(self: *Config) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn groupIndex(self: *const Config, name: []const u8) ?usize {
        for (self.groups, 0..) |g, i| {
            if (std.mem.eql(u8, g.name, name)) return i;
        }
        return null;
    }

    pub fn listenerIndex(self: *const Config, name: []const u8) ?usize {
        for (self.listeners, 0..) |l, i| {
            if (std.mem.eql(u8, l.name, name)) return i;
        }
        return null;
    }
};

pub const HostPort = struct {
    host: []const u8,
    port: u16,
};

/// Splits `host:port` or `[v6]:port`. Port must be numeric.
pub fn parseHostPort(text: []const u8) error{ MalformedAddress, InvalidPort }!HostPort {
    if (text.len == 0) return error.MalformedAddress;
    var host: []const u8 = undefined;
    var port_text: []const u8 = undefined;
    if (text[0] == '[') {
        const close = std.mem.indexOfScalar(u8, text, ']') orelse return error.MalformedAddress;
        if (close + 2 > text.len or text[close + 1] != ':') return error.MalformedAddress;
        host = text[1..close];
        port_text = text[close + 2 ..];
    } else {
        const colon = std.mem.lastIndexOfScalar(u8, text, ':') orelse return error.MalformedAddress;
        host = text[0..colon];
        port_text = text[colon + 1 ..];
    }
    if (host.len == 0 or port_text.len == 0) return error.MalformedAddress;
    if (port_text.len > 5) return error.InvalidPort;
    var port: u32 = 0;
    for (port_text) |c| {
        if (c < '0' or c > '9') return error.InvalidPort;
        port = port * 10 + (c - '0');
    }
    if (port > std.math.maxInt(u16)) return error.InvalidPort;
    return .{ .host = host, .port = @intCast(port) };
}

pub fn validHost(host: []const u8) bool {
    if (host.len == 0 or host.len > 255) return false;
    for (host) |c| {
        switch (c) {
            ' ', '\t', '/', '\\', '@', '?', '#', ',', ';' => return false,
            else => {},
        }
    }
    return true;
}

fn validCertificateHost(host: []const u8) bool {
    const name = if (std.mem.startsWith(u8, host, "*.")) host[2..] else host;
    if (name.len == 0 or std.mem.indexOfScalar(u8, name, '*') != null) return false;
    std.Io.net.HostName.validate(name) catch return false;
    return true;
}

pub fn isLoopbackHost(host: []const u8) bool {
    if (std.ascii.eqlIgnoreCase(host, "localhost")) return true;
    if (std.mem.eql(u8, host, "::1")) return true;
    if (std.mem.startsWith(u8, host, "127.")) return true;
    return false;
}

fn validMethodToken(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| {
        switch (c) {
            'a'...'z', 'A'...'Z', '0'...'9', '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~' => {},
            else => return false,
        }
    }
    return true;
}

threadlocal var diag_buffer: [1024]u8 = undefined;
threadlocal var diag_len: usize = 0;

fn diag(comptime fmt: []const u8, args: anytype) void {
    var w = std.Io.Writer.fixed(&diag_buffer);
    w.print(fmt, args) catch {};
    diag_len = w.end;
}

pub fn lastError() []const u8 {
    return diag_buffer[0..diag_len];
}

const ListenerView = struct { name: []const u8, address: []const u8, certificates: []const CertificateBinding = &.{}, h2c: bool = false, tls: bool = false };
const BackendRefView = struct { group: []const u8, weight: u32 = 1 };
const RouteView = struct {
    listener: []const u8,
    host: ?[]const u8 = null,
    path_prefix: ?[]const u8 = null,
    path_exact: ?[]const u8 = null,
    grpc_route: bool = false,
    grpc_service: ?[]const u8 = null,
    grpc_method: ?[]const u8 = null,
    header_matches: []const HeaderMatch = &.{},
    request_header_modifier: ?HeaderModifier = null,
    response_header_modifier: ?HeaderModifier = null,
    redirect: ?Redirect = null,
    backends: []const BackendRefView,
};
const HealthView = struct { path: []const u8 = "/", interval_ms: u32 = 0, grpc_service: []const u8 = "" };
const GroupView = struct {
    name: []const u8,
    protocol: []const u8 = "http1",
    endpoints: []const []const u8,
    health: HealthView = .{},
    server_name: ?[]const u8 = null,
    ca_file: ?[]const u8 = null,
};
const AdminView = struct { address: []const u8 };
const ProbeView = struct { address: []const u8 };
const ControlView = struct { socket: []const u8 };
const LimitsView = struct {
    max_connections: u32 = 1024,
    max_upstream_per_group: u32 = 64,
    max_idle_per_endpoint: u32 = 8,
    header_timeout_ms: u32 = 10_000,
    connect_timeout_ms: u32 = 5_000,
    idle_timeout_ms: u32 = 30_000,
    stream_idle_timeout_ms: u32 = 60_000,
};
const View = struct {
    schema_version: u32 = 1,
    listeners: []const ListenerView,
    routes: []const RouteView,
    backend_groups: []const GroupView,
    limits: LimitsView = .{},
    admin: ?AdminView = null,
    probe: ?ProbeView = null,
    control: ?ControlView = null,
    workers: ?u32 = null,
};

pub const ParseError = error{ InvalidConfig, OutOfMemory };

pub fn parse(gpa: std.mem.Allocator, bytes: []const u8) ParseError!Config {
    return parseInternal(gpa, bytes, false) catch |err| {
        std.debug.print("config: {s}\n", .{lastError()});
        return err;
    };
}

/// Managed generations may be empty after authorized route withdrawals.
pub fn parseManaged(gpa: std.mem.Allocator, bytes: []const u8) ParseError!Config {
    return parseInternal(gpa, bytes, true) catch |err| {
        std.debug.print("config: {s}\n", .{lastError()});
        return err;
    };
}

pub fn parseWithDiag(gpa: std.mem.Allocator, bytes: []const u8) ParseError!Config {
    return parseInternal(gpa, bytes, false);
}

fn parseInternal(gpa: std.mem.Allocator, bytes: []const u8, allow_empty_routes: bool) ParseError!Config {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    errdefer arena.deinit();
    const a = arena.allocator();

    const view = std.json.parseFromSliceLeaky(View, a, bytes, .{
        .ignore_unknown_fields = true,
        .allocate = .alloc_always,
    }) catch |err| {
        diag("invalid JSON: {s}", .{@errorName(err)});
        return error.InvalidConfig;
    };

    if (view.schema_version != 1) {
        diag("schema_version {d} is not supported (expected 1)", .{view.schema_version});
        return error.InvalidConfig;
    }
    if (view.listeners.len == 0) {
        diag("listeners: at least one listener is required", .{});
        return error.InvalidConfig;
    }
    if (view.routes.len == 0 and !allow_empty_routes) {
        diag("routes: at least one route is required", .{});
        return error.InvalidConfig;
    }
    if (view.backend_groups.len == 0 and !allow_empty_routes) for (view.routes) |route| {
        if (route.backends.len != 0) {
            diag("backend_groups: at least one group is required", .{});
            return error.InvalidConfig;
        }
    };
    const requested_workers = view.workers orelse 1;
    if (requested_workers == 0 or requested_workers > 64) {
        diag("workers must be in 1..64", .{});
        return error.InvalidConfig;
    }

    const listeners = try a.alloc(Listener, view.listeners.len);
    for (view.listeners, 0..) |lv, i| {
        if (lv.name.len == 0) {
            diag("listeners[{d}].name must not be empty", .{i});
            return error.InvalidConfig;
        }
        for (listeners[0..i]) |prev| {
            if (std.mem.eql(u8, prev.name, lv.name)) {
                diag("listeners[{d}].name duplicates \"{s}\"", .{ i, lv.name });
                return error.InvalidConfig;
            }
        }
        const hp = parseHostPort(lv.address) catch |err| {
            diag("listeners[{d}].address \"{s}\": {s}", .{ i, lv.address, @errorName(err) });
            return error.InvalidConfig;
        };
        if (!validHost(hp.host)) {
            diag("listeners[{d}].address has an invalid host", .{i});
            return error.InvalidConfig;
        }
        const tls_enabled = lv.tls or lv.certificates.len != 0;
        if (lv.certificates.len > 32) {
            diag("listeners[{d}].certificates supports at most 32 entries", .{i});
            return error.InvalidConfig;
        }
        if (tls_enabled and lv.certificates.len == 0 and !allow_empty_routes) {
            diag("listeners[{d}].tls requires a certificate in standalone mode", .{i});
            return error.InvalidConfig;
        }
        if (lv.h2c and tls_enabled) {
            diag("listeners[{d}].h2c requires a cleartext listener", .{i});
            return error.InvalidConfig;
        }
        for (lv.certificates, 0..) |binding, j| {
            const file_pair = binding.cert_file != null and binding.key_file != null;
            const pem_pair = binding.cert_pem != null and binding.key_pem != null;
            if (file_pair == pem_pair or
                (binding.cert_file != null) != (binding.key_file != null) or
                (binding.cert_pem != null) != (binding.key_pem != null))
            {
                diag("listeners[{d}].certificates[{d}] requires a PEM certificate and key", .{ i, j });
                return error.InvalidConfig;
            }
            if (file_pair) {
                if (binding.cert_file.?.len == 0 or binding.key_file.?.len == 0) {
                    diag("listeners[{d}].certificates[{d}] requires a PEM certificate and key", .{ i, j });
                    return error.InvalidConfig;
                }
            } else if (binding.cert_pem.?.len == 0 or binding.key_pem.?.len == 0 or
                binding.cert_pem.?.len > 16 * 1024 or binding.key_pem.?.len > 16 * 1024)
            {
                diag("listeners[{d}].certificates[{d}] PEM values must be in 1..16384 bytes", .{ i, j });
                return error.InvalidConfig;
            }
            if (j == 0) continue;
            const host = binding.host orelse {
                diag("listeners[{d}].certificates[{d}].host is required", .{ i, j });
                return error.InvalidConfig;
            };
            if (!validCertificateHost(host)) {
                diag("listeners[{d}].certificates[{d}].host is invalid", .{ i, j });
                return error.InvalidConfig;
            }
            for (lv.certificates[1..j]) |previous| {
                if (std.ascii.eqlIgnoreCase(host, previous.host.?)) {
                    diag("listeners[{d}].certificates has duplicate host names", .{i});
                    return error.InvalidConfig;
                }
            }
        }
        listeners[i] = .{
            .name = try a.dupe(u8, lv.name),
            .host = try lowerDup(a, hp.host),
            .port = hp.port,
            .certificates = lv.certificates,
            .h2c = lv.h2c,
            .tls = tls_enabled,
        };
    }

    const groups = try a.alloc(BackendGroup, view.backend_groups.len);
    for (view.backend_groups, 0..) |gv, i| {
        if (gv.name.len == 0) {
            diag("backend_groups[{d}].name must not be empty", .{i});
            return error.InvalidConfig;
        }
        for (groups[0..i]) |prev| {
            if (std.mem.eql(u8, prev.name, gv.name)) {
                diag("backend_groups[{d}].name duplicates \"{s}\"", .{ i, gv.name });
                return error.InvalidConfig;
            }
        }
        const protocol: Protocol = if (std.mem.eql(u8, gv.protocol, "http1"))
            .http1
        else if (std.mem.eql(u8, gv.protocol, "https"))
            .https
        else if (std.mem.eql(u8, gv.protocol, "h2c"))
            .h2c
        else if (std.mem.eql(u8, gv.protocol, "h2_tls"))
            .h2_tls
        else {
            diag("backend_groups[{d}].protocol \"{s}\" is not supported", .{ i, gv.protocol });
            return error.InvalidConfig;
        };
        if (gv.server_name) |name| {
            std.Io.net.HostName.validate(name) catch {
                diag("backend_groups[{d}].server_name is invalid", .{i});
                return error.InvalidConfig;
            };
        }
        if (gv.ca_file != null or gv.server_name != null) {
            if (protocol != .https and protocol != .h2_tls) {
                diag("backend_groups[{d}] has TLS settings on a cleartext protocol", .{i});
                return error.InvalidConfig;
            }
        }
        const endpoints = try a.alloc(Endpoint, gv.endpoints.len);
        for (gv.endpoints, 0..) |address, j| {
            const hp = parseHostPort(address) catch {
                diag("backend_groups[{d}].endpoints[{d}] \"{s}\": port must be numeric and in 1..65535", .{ i, j, address });
                return error.InvalidConfig;
            };
            const usable_host = if (std.Io.net.IpAddress.parse(hp.host, hp.port)) |_| true else |_| blk: {
                std.Io.net.HostName.validate(hp.host) catch break :blk false;
                break :blk true;
            };
            if (!usable_host or hp.port == 0) {
                diag("backend_groups[{d}].endpoints[{d}] \"{s}\" is not a valid endpoint", .{ i, j, address });
                return error.InvalidConfig;
            }
            for (endpoints[0..j]) |prev| {
                if (prev.port == hp.port and std.mem.eql(u8, prev.host, hp.host)) {
                    diag("backend_groups[{d}].endpoints[{d}] duplicates \"{s}\"", .{ i, j, address });
                    return error.InvalidConfig;
                }
            }
            endpoints[j] = .{ .host = try lowerDup(a, hp.host), .port = hp.port };
        }
        if (gv.health.path.len == 0 or gv.health.path[0] != '/') {
            diag("backend_groups[{d}].health.path must start with '/'", .{i});
            return error.InvalidConfig;
        }
        groups[i] = .{
            .name = try a.dupe(u8, gv.name),
            .protocol = protocol,
            .endpoints = endpoints,
            .health = .{ .path = try a.dupe(u8, gv.health.path), .interval_ms = gv.health.interval_ms, .grpc_service = gv.health.grpc_service },
            .server_name = gv.server_name,
            .ca_file = gv.ca_file,
        };
    }

    const routes = try a.alloc(Route, view.routes.len);
    for (view.routes, 0..) |rv, i| {
        var listener_index: ?usize = null;
        for (listeners, 0..) |l, li| {
            if (std.mem.eql(u8, l.name, rv.listener)) listener_index = li;
        }
        if (listener_index == null) {
            diag("routes[{d}].listener references unknown listener \"{s}\"", .{ i, rv.listener });
            return error.InvalidConfig;
        }
        const host_value = rv.host orelse "*";
        const wildcard_ok = std.mem.eql(u8, host_value, "*") or std.mem.startsWith(u8, host_value, "*.");
        if (!validHost(host_value) or (std.mem.indexOfScalar(u8, host_value, '*') != null and !wildcard_ok)) {
            diag("routes[{d}].host \"{s}\" is not a valid host or wildcard", .{ i, host_value });
            return error.InvalidConfig;
        }
        if (rv.path_exact != null and rv.path_prefix != null) {
            diag("routes[{d}] cannot set both path_prefix and path_exact", .{i});
            return error.InvalidConfig;
        }
        const path_prefix = rv.path_prefix orelse "/";
        if (rv.path_exact) |path| {
            if (path.len == 0 or path[0] != '/' or std.mem.indexOfAny(u8, path, "?# ") != null) {
                diag("routes[{d}].path_exact must start with '/' and not contain '?', '#', or spaces", .{i});
                return error.InvalidConfig;
            }
        } else {
            if (path_prefix.len == 0 or path_prefix[0] != '/') {
                diag("routes[{d}].path_prefix must start with '/'", .{i});
                return error.InvalidConfig;
            }
            if (std.mem.indexOfAny(u8, path_prefix, "?# ") != null) {
                diag("routes[{d}].path_prefix must not contain '?', '#', or spaces", .{i});
                return error.InvalidConfig;
            }
        }
        const backends = try a.alloc(WeightedGroup, rv.backends.len);
        var total: u64 = 0;
        for (rv.backends, 0..) |bv, bi| {
            var group_index: ?usize = null;
            for (groups, 0..) |g, gi| {
                if (std.mem.eql(u8, g.name, bv.group)) group_index = gi;
            }
            if (group_index == null) {
                diag("routes[{d}].backends[{d}].group references unknown backend_group \"{s}\"", .{ i, bi, bv.group });
                return error.InvalidConfig;
            }
            total += bv.weight;
            backends[bi] = .{
                .group = try a.dupe(u8, bv.group),
                .group_index = group_index.?,
                .weight = bv.weight,
            };
        }
        if (rv.backends.len != 0 and total == 0) {
            diag("routes[{d}].backends all have weight 0", .{i});
            return error.InvalidConfig;
        }
        if (rv.grpc_service) |service| {
            if (!validGrpcName(service, true)) return error.InvalidConfig;
        }
        if (rv.grpc_method) |method| {
            if (rv.grpc_service == null or !validGrpcName(method, false)) return error.InvalidConfig;
        }
        for (rv.header_matches) |header| {
            if (!validHeaderName(header.name) or !validHeaderValue(header.value)) return error.InvalidConfig;
        }
        if (!validHeaderModifier(rv.request_header_modifier) or !validHeaderModifier(rv.response_header_modifier)) {
            diag("routes[{d}] has invalid HTTP header modifier", .{i});
            return error.InvalidConfig;
        }
        if (rv.redirect) |redirect| {
            if (!validHost(redirect.hostname) or std.mem.indexOfScalar(u8, redirect.hostname, '*') != null or
                (redirect.status_code != 301 and redirect.status_code != 302 and redirect.status_code != 303 and redirect.status_code != 307 and redirect.status_code != 308))
            {
                diag("routes[{d}] has invalid redirect", .{i});
                return error.InvalidConfig;
            }
        }
        routes[i] = .{
            .listener = try a.dupe(u8, rv.listener),
            .listener_index = listener_index.?,
            .host = try lowerDup(a, host_value),
            .path_prefix = try a.dupe(u8, path_prefix),
            .path_exact = if (rv.path_exact) |path| try a.dupe(u8, path) else null,
            .grpc_route = rv.grpc_route or rv.grpc_service != null,
            .grpc_service = if (rv.grpc_service) |s| try a.dupe(u8, s) else null,
            .grpc_method = if (rv.grpc_method) |m| try a.dupe(u8, m) else null,
            .header_matches = rv.header_matches,
            .request_header_modifier = rv.request_header_modifier,
            .response_header_modifier = rv.response_header_modifier,
            .redirect = rv.redirect,
            .backends = backends,
        };
    }

    for (routes, 0..) |r, i| {
        for (routes[0..i]) |prev| {
            if (prev.listener_index != r.listener_index) continue;
            if (!std.mem.eql(u8, prev.host, r.host)) continue;
            if (!std.mem.eql(u8, prev.path_prefix, r.path_prefix) or !sameName(prev.path_exact, r.path_exact)) continue;
            if (prev.grpc_route != r.grpc_route or !sameName(prev.grpc_service, r.grpc_service) or !sameName(prev.grpc_method, r.grpc_method)) continue;
            if (!sameHeaderMatches(prev.header_matches, r.header_matches)) continue;
            diag("routes[{d}] duplicates route {d} for the same listener, host, and path_prefix", .{ i, i });
            return error.InvalidConfig;
        }
    }

    var admin: ?Admin = null;
    if (view.admin) |av| {
        const hp = parseHostPort(av.address) catch {
            diag("admin.address \"{s}\" must be host:port", .{av.address});
            return error.InvalidConfig;
        };
        if (!isLoopbackHost(hp.host)) {
            diag("admin.address must be a loopback address; the read-only listener has no authentication", .{});
            return error.InvalidConfig;
        }
        admin = .{ .host = try lowerDup(a, hp.host), .port = hp.port };
    }

    var probe: ?Probe = null;
    if (view.probe) |pv| {
        const hp = parseHostPort(pv.address) catch {
            diag("probe.address \"{s}\" must be host:port", .{pv.address});
            return error.InvalidConfig;
        };
        probe = .{ .host = try lowerDup(a, hp.host), .port = hp.port };
    }

    var control: ?Control = null;
    if (view.control) |cv| {
        if (cv.socket.len == 0) {
            diag("control.socket must not be empty", .{});
            return error.InvalidConfig;
        }
        if (std.mem.indexOfScalar(u8, cv.socket, ':') != null) {
            const hp = parseHostPort(cv.socket) catch {
                diag("control.socket \"{s}\" must be host:port or a filesystem path", .{cv.socket});
                return error.InvalidConfig;
            };
            if (!isLoopbackHost(hp.host)) {
                diag("control.socket must be loopback or a unix socket; reload/shutdown are unauthenticated", .{});
                return error.InvalidConfig;
            }
        }
        control = .{ .socket = try a.dupe(u8, cv.socket) };
    }

    return .{
        .arena = arena,
        .schema_version = view.schema_version,
        .source_hash = std.hash.Wyhash.hash(0, bytes),
        .listeners = listeners,
        .routes = routes,
        .groups = groups,
        .limits = .{
            .max_connections = view.limits.max_connections,
            .max_upstream_per_group = view.limits.max_upstream_per_group,
            .max_idle_per_endpoint = view.limits.max_idle_per_endpoint,
            .header_timeout_ms = view.limits.header_timeout_ms,
            .connect_timeout_ms = view.limits.connect_timeout_ms,
            .idle_timeout_ms = view.limits.idle_timeout_ms,
            .stream_idle_timeout_ms = view.limits.stream_idle_timeout_ms,
        },
        .admin = admin,
        .probe = probe,
        .control = control,
        .workers = requested_workers,
        .workers_explicit = view.workers != null,
    };
}

fn validHeaderModifier(modifier: ?HeaderModifier) bool {
    const m = modifier orelse return true;
    if (m.add.len + m.set.len + m.remove.len > 32) return false;
    for (m.add) |field| if (!validHeaderName(field.name) or !validHeaderValue(field.value)) return false;
    for (m.set) |field| if (!validHeaderName(field.name) or !validHeaderValue(field.value)) return false;
    for (m.remove) |name| if (!validHeaderName(name)) return false;
    return true;
}

pub fn validHeaderName(name: []const u8) bool {
    if (name.len == 0 or name.len > 256) return false;
    for (name) |c| {
        if ((c >= 'a' and c <= 'z') or (c >= 'A' and c <= 'Z') or (c >= '0' and c <= '9')) continue;
        if (std.mem.indexOfScalar(u8, "!#$%&'*+-.^_`|~", c) != null) continue;
        return false;
    }
    return true;
}

pub fn validHeaderValue(value: []const u8) bool {
    if (value.len > 8 * 1024) return false;
    for (value) |c| if ((c < 32 and c != '\t') or c == 127) return false;
    return true;
}

fn validGrpcName(name: []const u8, allow_dots: bool) bool {
    if (name.len == 0 or name.len > 255) return false;
    var parts = std.mem.splitScalar(u8, name, '.');
    while (parts.next()) |part| {
        if (part.len == 0 or !(std.ascii.isAlphabetic(part[0]) or part[0] == '_')) return false;
        for (part[1..]) |c| if (!(std.ascii.isAlphanumeric(c) or c == '_')) return false;
        if (!allow_dots and parts.index != null) return false;
    }
    return true;
}

fn sameName(a: ?[]const u8, b: ?[]const u8) bool {
    return if (a) |x| if (b) |y| std.mem.eql(u8, x, y) else false else b == null;
}

fn sameHeaderMatches(a: []const HeaderMatch, b: []const HeaderMatch) bool {
    if (a.len != b.len) return false;
    for (a, b) |left, right| {
        if (!std.mem.eql(u8, left.name, right.name) or !std.mem.eql(u8, left.value, right.value)) return false;
    }
    return true;
}

fn lowerDup(a: std.mem.Allocator, s: []const u8) ![]const u8 {
    const out = try a.alloc(u8, s.len);
    for (s, 0..) |c, i| out[i] = std.ascii.toLower(c);
    return out;
}

test "config parses a minimal HTTP route" {
    const bytes =
        \\{
        \\  "schema_version": 1,
        \\  "listeners": [{"name":"web","address":"127.0.0.1:8080"}],
        \\  "routes": [{"listener":"web","host":"localhost","path_prefix":"/","backends":[{"group":"origin","weight":1}]}],
        \\  "backend_groups": [{"name":"origin","protocol":"http1","endpoints":["127.0.0.1:8081"]}],
        \\  "control": {"socket":"127.0.0.1:9091"}
        \\}
    ;
    var cfg = try parse(std.testing.allocator, bytes);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(u32, 1), cfg.schema_version);
    try std.testing.expect(cfg.control != null);
    try std.testing.expectEqualStrings("127.0.0.1:9091", cfg.control.?.socket);
    try std.testing.expectEqual(@as(usize, 1), cfg.listeners.len);
    try std.testing.expectEqual(@as(u16, 8080), cfg.listeners[0].port);
    try std.testing.expectEqualStrings("localhost", cfg.routes[0].host);
    try std.testing.expectEqual(@as(usize, 0), cfg.routes[0].backends[0].group_index);
    try std.testing.expectEqual(@as(u16, 8081), cfg.groups[0].endpoints[0].port);
}

test "config rejects an unknown backend group" {
    const bytes =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[{"group":"missing"}]}],
        \\ "backend_groups":[{"name":"origin","endpoints":["127.0.0.1:1"]}]}
    ;
    try std.testing.expectError(error.InvalidConfig, parseWithDiag(std.testing.allocator, bytes));
    try std.testing.expect(std.mem.indexOf(u8, lastError(), "unknown backend_group") != null);
}

test "config rejects a non-loopback control socket" {
    const bytes =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[{"group":"origin"}]}],
        \\ "backend_groups":[{"name":"origin","endpoints":["127.0.0.1:1"]}],
        \\ "control":{"socket":"0.0.0.0:9001"}}
    ;
    try std.testing.expectError(error.InvalidConfig, parseWithDiag(std.testing.allocator, bytes));
    try std.testing.expect(std.mem.indexOf(u8, lastError(), "loopback") != null);
}

test "config rejects a non-loopback admin listener" {
    const bytes =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[{"group":"origin"}]}],
        \\ "backend_groups":[{"name":"origin","endpoints":["127.0.0.1:1"]}],
        \\ "admin":{"address":"0.0.0.0:9000"}}
    ;
    try std.testing.expectError(error.InvalidConfig, parseWithDiag(std.testing.allocator, bytes));
    try std.testing.expect(std.mem.indexOf(u8, lastError(), "loopback") != null);
}

test "config allows remote probe listener without exposing admin endpoints" {
    const bytes =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[{"group":"origin"}]}],
        \\ "backend_groups":[{"name":"origin","endpoints":["127.0.0.1:1"]}],
        \\ "admin":{"address":"127.0.0.1:9000"},"probe":{"address":"0.0.0.0:9001"}}
    ;
    var cfg = try parse(std.testing.allocator, bytes);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(u16, 9001), cfg.probe.?.port);
}

test "config rejects a non-numeric endpoint port" {
    const bytes =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[{"group":"origin"}]}],
        \\ "backend_groups":[{"name":"origin","endpoints":["127.0.0.1:http"]}]}
    ;
    try std.testing.expectError(error.InvalidConfig, parseWithDiag(std.testing.allocator, bytes));
    try std.testing.expect(std.mem.indexOf(u8, lastError(), "port must be numeric") != null);
}

test "managed config can publish an empty route set for withdrawal" {
    const bytes =
        \\{"listeners":[{"name":"web","address":"0.0.0.0:8080"}],"routes":[],"backend_groups":[],"control":{"socket":"/run/seimbang/control.sock"}}
    ;
    var cfg = try parseManaged(std.testing.allocator, bytes);
    defer cfg.deinit();
    try std.testing.expectEqual(@as(usize, 0), cfg.routes.len);
    try std.testing.expectError(error.InvalidConfig, parseWithDiag(std.testing.allocator, bytes));
}

test "managed TLS listener keeps TLS mode when certificate is removed" {
    const bytes =
        \\{"listeners":[{"name":"secure","address":"0.0.0.0:8443","tls":true}],"routes":[{"listener":"secure","path_prefix":"/","backends":[{"group":"origin"}]}],"backend_groups":[{"name":"origin","endpoints":["127.0.0.1:8080"]}]}
    ;
    var cfg = try parseManaged(std.testing.allocator, bytes);
    defer cfg.deinit();
    try std.testing.expect(cfg.listeners[0].tls);
    try std.testing.expectError(error.InvalidConfig, parseWithDiag(std.testing.allocator, bytes));
}
