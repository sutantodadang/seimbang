//! Linux worker lifecycle and the HTTP/1.1 reverse-proxy path.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const builtin = @import("builtin");
const linux = builtin.os.tag == .linux;
const h2_preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const zio = if (linux) @import("zio") else void;
const config = @import("config.zig");
const config_store = @import("config_store.zig");
const route = @import("route.zig");
const health = @import("health.zig");
const http1 = @import("http1.zig");
const http2 = if (linux) @import("http2.zig") else struct {};
const grpc = if (linux) @import("grpc.zig") else struct {};
const http2_http1 = if (linux) @import("http2_http1.zig") else struct {};
const h2_sessions = if (linux) @import("h2_sessions.zig") else struct {};
const H2SessionPool = if (linux) h2_sessions.Pool else struct {};
const netutil = @import("netutil.zig");
const upstream = @import("upstream.zig");
const tls = @import("tls.zig");
const admin = @import("admin.zig");
const telemetry = @import("telemetry.zig");

pub const ServeOptions = struct {
    config_path: []const u8,
    managed: bool = false,
};

const Ctx = struct {
    allocator: std.mem.Allocator,
    io: Io,
    store: *config_store.Store,
    pools: *upstream.Pools,
    h2: *H2SessionPool,
    counters: *telemetry.Counters,
    config_path: []const u8,
    managed: bool,
    ready: *std.atomic.Value(bool),
    applying: std.atomic.Value(bool) = .init(false),
    running: std.atomic.Value(bool) = .init(true),
    active_connections: std.atomic.Value(u32) = .init(0),
    clients: Io.Group = .init,
    max_connections: u32,
    group_count: usize,
    header_timeout_ms: u32,
    idle_timeout_ms: u32,
    bound: []const admin.BoundListener,
    shutdown: *Io.Semaphore,
    draining: Io.Event = .unset,
    active_probes: std.atomic.Value(usize) = .init(0),
};

pub fn serve(init: std.process.Init, options: ServeOptions) !void {
    const gpa = init.gpa;

    var cfg = try loadConfig(gpa, init.io, options.config_path, options.managed);
    const worker_count = if (cfg.workers_explicit) cfg.workers else detectCpuWorkers(gpa, init.io, cfg.workers);
    const runtime = if (linux) zio.Runtime.init(gpa, .{ .executors = .exact(@intCast(worker_count)) }) catch |err| {
        cfg.deinit();
        return err;
    } else {};
    defer if (linux) runtime.deinit();
    const io = if (linux) runtime.io() else init.io;
    const snap = config_store.Snapshot.create(gpa, io, cfg, 1) catch |err| {
        cfg.deinit();
        return err;
    };
    var store = config_store.Store.init(gpa, io, snap);
    defer store.deinit();

    var pools = try upstream.Pools.init(gpa, io, snap.config.groups, snap.config.limits);
    defer pools.deinit();
    var h2_pool: H2SessionPool = if (linux) try h2_sessions.Pool.init(gpa, io, &pools) else .{};
    defer if (linux) h2_pool.deinit();

    var counters: telemetry.Counters = .{};
    var servers = std.ArrayList(net.Server).empty;
    defer {
        for (servers.items) |*s| s.deinit(io);
        servers.deinit(gpa);
    }
    var bound = std.ArrayList(admin.BoundListener).empty;
    defer {
        for (bound.items) |b| {
            gpa.free(b.name);
            gpa.free(b.address);
        }
        bound.deinit(gpa);
    }

    for (snap.config.listeners) |listener| {
        if (!linux and listener.h2c) return error.UnsupportedHttp2Platform;
        const address = net.IpAddress.parse(listener.host, listener.port) catch {
            std.log.err("listener {s}: unsupported address {s}", .{ listener.name, listener.host });
            return error.InvalidListenAddress;
        };
        const server = address.listen(io, .{ .kernel_backlog = 128, .reuse_address = builtin.os.tag != .windows }) catch |err| {
            std.log.err("listener {s} failed to bind: {t}", .{ listener.name, err });
            return err;
        };
        errdefer server.socket.close(io);
        var addr_buf: [128]u8 = undefined;
        const addr_text = try std.fmt.bufPrint(&addr_buf, "{f}", .{server.socket.address});
        const name = try gpa.dupe(u8, listener.name);
        errdefer gpa.free(name);
        const address_text = try gpa.dupe(u8, addr_text);
        errdefer gpa.free(address_text);
        try bound.ensureUnusedCapacity(gpa, 1);
        try servers.ensureUnusedCapacity(gpa, 1);
        bound.appendAssumeCapacity(.{ .name = name, .address = address_text, .tls = listener.tls, .h2c = listener.h2c });
        servers.appendAssumeCapacity(server);
    }

    var ready = std.atomic.Value(bool).init(!options.managed);
    var shutdown_sem: Io.Semaphore = .{ .permits = 0 };

    var ctx: Ctx = .{
        .allocator = gpa,
        .io = io,
        .store = &store,
        .pools = &pools,
        .h2 = &h2_pool,
        .counters = &counters,
        .config_path = options.config_path,
        .managed = options.managed,
        .ready = &ready,
        .max_connections = snap.config.limits.max_connections,
        .group_count = snap.config.groups.len,
        .header_timeout_ms = snap.config.limits.header_timeout_ms,
        .idle_timeout_ms = snap.config.limits.idle_timeout_ms,
        .bound = bound.items,
        .shutdown = &shutdown_sem,
    };

    var admin_state: admin.State = .{
        .store = &store,
        .counters = &counters,
        .bound = bound.items,
        .ready = &ready,
        .pools = &pools,
    };
    var admin_server: ?net.Server = null;
    if (snap.config.admin) |a| {
        const address = net.IpAddress.parse(a.host, a.port) catch return error.InvalidAdminAddress;
        admin_server = address.listen(io, .{ .kernel_backlog = 32, .reuse_address = builtin.os.tag != .windows }) catch |err| {
            std.log.err("admin listener failed to bind: {t}", .{err});
            return err;
        };
    }
    defer if (admin_server) |*s| s.deinit(io);

    var probe_server: ?net.Server = null;
    if (snap.config.probe) |p| {
        const address = net.IpAddress.parse(p.host, p.port) catch return error.InvalidProbeAddress;
        probe_server = address.listen(io, .{ .kernel_backlog = 32, .reuse_address = builtin.os.tag != .windows }) catch |err| {
            std.log.err("probe listener failed to bind: {t}", .{err});
            return err;
        };
    }
    defer if (probe_server) |*s| s.deinit(io);

    var control: ?ControlListener = null;
    const control_path = if (snap.config.control) |c| try gpa.dupe(u8, c.socket) else null;
    defer if (control_path) |path| gpa.free(path);
    if (control_path) |path| {
        control = try ControlListener.bind(io, path);
        std.log.info("control socket {s}", .{path});
    }
    defer if (control) |*c| c.deinit(io);

    var listeners: Io.Group = .init;
    defer {
        ready.store(false, .release);
        ctx.running.store(false, .release);
        listeners.cancel(io);
        ctx.clients.cancel(io);
    }
    for (servers.items, 0..) |*server, listener_index| {
        var worker: u32 = 0;
        while (worker < worker_count) : (worker += 1) {
            try listeners.concurrent(io, listenerLoop, .{ &ctx, server, listener_index });
        }
    }
    if (admin_server) |*server| try listeners.concurrent(io, adminLoopThread, .{ io, server, &admin_state, &ctx });
    if (probe_server) |*server| try listeners.concurrent(io, probeHttpLoopThread, .{ io, server, &ready, &ctx });
    try listeners.concurrent(io, probeLoop, .{&ctx});
    if (!options.managed) ready.store(true, .release);
    if (control) |*listener| try listeners.concurrent(io, controlLoopThread, .{ listener, &ctx });
    std.log.info("Seimbang serving generation 1 on {d} listener(s)", .{bound.items.len});

    shutdown_sem.wait(io) catch {};
    ctx.running.store(false, .release);
    ready.store(false, .release);
    ctx.draining.set(io);
    listeners.cancel(io);
    var waited_ms: u64 = 0;
    while (ctx.active_connections.load(.acquire) > 0 and waited_ms < 3000) : (waited_ms += 20) {
        Io.sleep(io, Io.Duration.fromMilliseconds(20), .awake) catch {};
    }
    ctx.clients.cancel(io);
    std.log.info("Seimbang stopped", .{});
}

/// Explicit worker counts win. Otherwise size the executor pool from the
/// container CPU quota so a 2-CPU allocation is not served by one worker.
fn detectCpuWorkers(gpa: std.mem.Allocator, io: Io, fallback: u32) u32 {
    if (builtin.os.tag != .linux) return fallback;
    if (std.Io.Dir.cwd().readFileAlloc(io, "/sys/fs/cgroup/cpu.max", gpa, .limited(128))) |text| {
        defer gpa.free(text);
        if (parseCpuMax(text)) |workers| return workers;
    } else |_| {}
    const quota_text = std.Io.Dir.cwd().readFileAlloc(io, "/sys/fs/cgroup/cpu/cpu.cfs_quota_us", gpa, .limited(64)) catch return fallback;
    defer gpa.free(quota_text);
    const period_text = std.Io.Dir.cwd().readFileAlloc(io, "/sys/fs/cgroup/cpu/cpu.cfs_period_us", gpa, .limited(64)) catch return fallback;
    defer gpa.free(period_text);
    const quota = std.fmt.parseInt(i64, std.mem.trim(u8, quota_text, " \t\r\n"), 10) catch return fallback;
    const period = std.fmt.parseInt(i64, std.mem.trim(u8, period_text, " \t\r\n"), 10) catch return fallback;
    return workersFromQuota(quota, period) orelse fallback;
}

fn parseCpuMax(text: []const u8) ?u32 {
    var tokens = std.mem.tokenizeAny(u8, text, " \t\r\n");
    const quota_text = tokens.next() orelse return null;
    const period_text = tokens.next() orelse return null;
    if (std.mem.eql(u8, quota_text, "max")) return null;
    const quota = std.fmt.parseInt(i64, quota_text, 10) catch return null;
    const period = std.fmt.parseInt(i64, period_text, 10) catch return null;
    return workersFromQuota(quota, period);
}

fn workersFromQuota(quota: i64, period: i64) ?u32 {
    if (quota <= 0 or period <= 0) return null;
    const rounded = @divFloor(quota + period - 1, period);
    return @intCast(@min(@as(i64, 64), @max(@as(i64, 1), rounded)));
}

test "CPU quota defaults round fractional cores up and clamp to worker limits" {
    try std.testing.expectEqual(@as(?u32, null), parseCpuMax("max 100000\n"));
    try std.testing.expectEqual(@as(?u32, null), parseCpuMax("0 100000\n"));
    try std.testing.expectEqual(@as(?u32, 1), parseCpuMax("50000 100000\n"));
    try std.testing.expectEqual(@as(?u32, 2), parseCpuMax("200000 100000\n"));
    try std.testing.expectEqual(@as(?u32, 3), parseCpuMax("250000 100000\n"));
    try std.testing.expectEqual(@as(?u32, 64), workersFromQuota(128 * 100000, 100000));
    try std.testing.expectEqual(@as(?u32, null), workersFromQuota(-1, 100000));
}

fn loadConfig(gpa: std.mem.Allocator, io: Io, path: []const u8, managed: bool) !config.Config {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(1 << 20));
    defer gpa.free(bytes);
    return if (managed) config.parseManaged(gpa, bytes) else config.parse(gpa, bytes);
}

const ProbeSlot = struct {
    group: usize,
    endpoint: usize,
    next_due_ns: i96,
};

const max_probe_concurrency = 8;

fn probeTask(ctx: *Ctx, snap: *config_store.Snapshot, group_index: usize, endpoint_index: usize) void {
    defer {
        _ = ctx.active_probes.fetchSub(1, .monotonic);
        ctx.store.release(snap);
    }
    probeEndpoint(ctx, snap, group_index, endpoint_index);
}

fn probeEndpoint(ctx: *Ctx, snap: *config_store.Snapshot, group_index: usize, endpoint_index: usize) void {
    const group = snap.config.groups[group_index];
    const endpoint = group.endpoints[endpoint_index];
    const interval_ms = group.health.interval_ms;
    const h2_origin = group.protocol == .h2c or group.protocol == .h2_tls;
    const policy: ?tls.UpstreamPolicy = if (snap.tls_material.roots[group_index]) |roots| .{
        .roots = roots,
        .name = group.server_name orelse endpoint.host,
        .h2 = group.protocol == .h2_tls,
    } else null;
    const healthy = if (linux and h2_origin)
        probeGrpc(ctx, endpoint, group.health.grpc_service, interval_ms, policy)
    else
        health.probeHttp(ctx.allocator, ctx.io, endpoint.host, endpoint.port, group.health.path, interval_ms, policy, linux);
    if (healthy) {
        snap.registry.setConfigured(group_index, endpoint_index, true);
        snap.registry.markSuccess(group_index, endpoint_index);
    } else {
        snap.registry.setConfigured(group_index, endpoint_index, false);
        snap.registry.markFailure(group_index, endpoint_index, nowNs(ctx.io));
    }
}

/// Bounded standalone active health checks. Each endpoint keeps its own due
/// time and probes run in bounded concurrent batches; late results update only
/// the pinned generation snapshot they were started with.
fn probeLoop(ctx: *Ctx) void {
    const io = ctx.io;
    var slots: std.ArrayList(ProbeSlot) = .empty;
    defer slots.deinit(ctx.allocator);
    var generation: u64 = 0;
    while (ctx.running.load(.acquire)) {
        const snap = ctx.store.acquire();
        const now = Io.Timestamp.now(io, .awake).nanoseconds;
        if (snap.generation != generation) {
            slots.clearRetainingCapacity();
            for (snap.config.groups, 0..) |group, gi| {
                if (group.health.interval_ms == 0) continue;
                const h2_origin = group.protocol == .h2c or group.protocol == .h2_tls;
                if (h2_origin and !linux) continue;
                for (group.endpoints, 0..) |_, ei| {
                    slots.append(ctx.allocator, .{ .group = gi, .endpoint = ei, .next_due_ns = now }) catch break;
                }
            }
            generation = snap.generation;
        }
        if (slots.items.len == 0) {
            ctx.store.release(snap);
            Io.sleep(io, Io.Duration.fromSeconds(1), .awake) catch return;
            continue;
        }
        var next_due: i96 = std.math.maxInt(i96);
        var due_count: usize = 0;
        for (slots.items) |*slot| {
            if (slot.next_due_ns <= now) due_count += 1 else next_due = @min(next_due, slot.next_due_ns);
        }
        if (due_count == 0) {
            ctx.store.release(snap);
            const wait_ns = @max(@as(i96, 0), next_due - now);
            const wait_ms: i64 = @intCast(@min(@divTrunc(wait_ns, std.time.ns_per_ms), 1000));
            Io.sleep(io, Io.Duration.fromMilliseconds(@max(@as(i64, 1), wait_ms)), .awake) catch return;
            continue;
        }
        var launched: usize = 0;
        for (slots.items) |*slot| {
            if (slot.next_due_ns > now) continue;
            if (ctx.active_probes.load(.monotonic) >= max_probe_concurrency) break;
            const interval_ms = snap.config.groups[slot.group].health.interval_ms;
            const probe_snap = ctx.store.acquire();
            _ = ctx.active_probes.fetchAdd(1, .monotonic);
            ctx.clients.concurrent(io, probeTask, .{ ctx, probe_snap, slot.group, slot.endpoint }) catch {
                _ = ctx.active_probes.fetchSub(1, .monotonic);
                ctx.store.release(probe_snap);
                continue;
            };
            slot.next_due_ns = now + @as(i96, interval_ms) * std.time.ns_per_ms;
            launched += 1;
        }
        ctx.store.release(snap);
        if (launched == 0) Io.sleep(io, Io.Duration.fromMilliseconds(10), .awake) catch return;
    }
}

fn probeGrpc(ctx: *Ctx, endpoint: config.Endpoint, service: []const u8, interval_ms: u32, policy: ?tls.UpstreamPolicy) bool {
    const timeout_ms = @min(interval_ms, 5000);
    const connection = upstream.dial(ctx.allocator, ctx.io, endpoint, timeout_ms, policy, true) catch return false;
    defer {
        connection.conn.close();
        ctx.allocator.destroy(connection);
    }
    const authority = if (policy) |p| p.name else endpoint.host;
    return grpc.checkHealth(ctx.allocator, &connection.conn, authority, service, timeout_ms) catch false;
}

fn listenerLoop(ctx: *Ctx, server: *net.Server, listener_index: usize) void {
    const io = ctx.io;
    while (ctx.running.load(.acquire)) {
        const stream = server.accept(io) catch {
            if (!ctx.running.load(.acquire)) return;
            continue;
        };
        if (!ctx.running.load(.acquire)) {
            stream.close(io);
            return;
        }
        const active = ctx.active_connections.fetchAdd(1, .monotonic) + 1;
        _ = ctx.counters.accepted_connections.fetchAdd(1, .monotonic);
        _ = ctx.counters.active_connections.store(active, .monotonic);
        if (active > ctx.max_connections) {
            _ = ctx.active_connections.fetchSub(1, .monotonic);
            _ = ctx.counters.active_connections.store(active - 1, .monotonic);
            _ = ctx.counters.refused_connections.fetchAdd(1, .monotonic);
            refuse(ctx, listener_index, io, stream);
            continue;
        }
        ctx.clients.concurrent(io, clientThread, .{ ctx, listener_index, stream }) catch {
            _ = ctx.active_connections.fetchSub(1, .monotonic);
            _ = ctx.counters.active_connections.store(active - 1, .monotonic);
            stream.close(io);
        };
    }
}

fn clientThread(ctx: *Ctx, listener_index: usize, stream: net.Stream) void {
    netutil.disableNagle(stream);
    handleClient(ctx, listener_index, stream) catch {};
}

fn adminClientThread(io: Io, stream: net.Stream, state: *admin.State) void {
    admin.handleConnection(io, stream, state) catch {};
}

fn probeClientThread(io: Io, stream: net.Stream, ready: *std.atomic.Value(bool)) void {
    admin.handleProbeConnection(io, stream, ready) catch {};
}

fn controlClientThread(ctx: *Ctx, stream: net.Stream, trusted: bool) void {
    handleControl(ctx, stream, trusted) catch {};
}

fn adminLoopThread(io: Io, server: *net.Server, state: *admin.State, ctx: *Ctx) void {
    while (ctx.running.load(.acquire)) {
        const stream = server.accept(io) catch {
            if (!ctx.running.load(.acquire)) return;
            continue;
        };
        ctx.clients.concurrent(io, adminClientThread, .{ io, stream, state }) catch stream.close(io);
    }
}

fn probeHttpLoopThread(io: Io, server: *net.Server, ready: *std.atomic.Value(bool), ctx: *Ctx) void {
    while (ctx.running.load(.acquire)) {
        const stream = server.accept(io) catch {
            if (!ctx.running.load(.acquire)) return;
            continue;
        };
        ctx.clients.concurrent(io, probeClientThread, .{ io, stream, ready }) catch stream.close(io);
    }
}

fn controlLoopThread(listener: *ControlListener, ctx: *Ctx) void {
    const io = ctx.io;
    while (ctx.running.load(.acquire)) {
        const accepted = listener.accept(io) catch {
            if (!ctx.running.load(.acquire)) return;
            continue;
        };
        ctx.clients.concurrent(io, controlClientThread, .{ ctx, accepted.stream, accepted.trusted }) catch accepted.stream.close(io);
    }
}

fn refuse(ctx: *Ctx, listener_index: usize, io: Io, stream: net.Stream) void {
    const snap = ctx.store.acquire();
    const listener = snap.config.listeners[listener_index];
    const can_reply = !listener.tls and !listener.h2c;
    ctx.store.release(snap);
    if (!can_reply) {
        stream.close(io);
        return;
    }
    var conn = http1.Conn.init(io, stream);
    defer stream.close(io);
    conn.sendSimple(503, "Service Unavailable", "connection limit reached\n", false, .{ .duration = .{ .raw = Io.Duration.fromSeconds(1), .clock = .awake } });
}

fn handleClient(ctx: *Ctx, listener_index: usize, stream: net.Stream) Io.Cancelable!void {
    const io = ctx.io;
    var client = http1.Conn.init(io, stream);
    defer {
        client.close();
        const remaining = ctx.active_connections.fetchSub(1, .monotonic) - 1;
        _ = ctx.counters.active_connections.store(remaining, .monotonic);
    }
    var h2_mode = false;
    var detect_h2c = false;
    var idle_ms = ctx.header_timeout_ms;
    {
        const snap = ctx.store.acquire();
        defer ctx.store.release(snap);
        const listener = snap.config.listeners[listener_index];
        detect_h2c = listener.h2c;
        idle_ms = snap.config.limits.stream_idle_timeout_ms;
        if (listener.tls) {
            if (listener.certificates.len == 0) return;
            client.transport = tls.Transport.accept(ctx.allocator, io, stream, &snap.tls_material, listener_index, ms(snap.config.limits.header_timeout_ms)) catch return;
            h2_mode = client.transport.?.negotiated_h2;
        }
    }
    if (detect_h2c) h2_mode = client.matchesPrefix(h2_preface, ms(ctx.header_timeout_ms)) catch false;
    if (!ctx.ready.load(.acquire)) {
        if (linux and h2_mode) {
            serveHttp2(ctx, listener_index, &client, idle_ms) catch {};
        } else {
            client.sendSimple(503, "Service Unavailable", "proxy not ready\n", false, ms(ctx.header_timeout_ms));
        }
        return;
    }
    if (linux and h2_mode) {
        serveHttp2(ctx, listener_index, &client, idle_ms) catch {};
        return;
    }
    var selection = route.SelectionState.init(ctx.allocator, ctx.group_count) catch return;
    defer selection.deinit(ctx.allocator);

    var first_request = true;
    request_loop: while (ctx.running.load(.acquire)) {
        const header_timeout = ms(ctx.header_timeout_ms);
        const request_timeout = if (first_request) header_timeout else ms(ctx.idle_timeout_ms);

        const req = client.readRequest(request_timeout) catch |err| {
            switch (err) {
                error.Timeout => client.sendSimple(408, "Request Timeout", "request timeout\n", false, request_timeout),
                else => client.sendSimple(400, "Bad Request", "malformed request\n", false, request_timeout),
            }
            return;
        } orelse return;
        first_request = false;
        _ = ctx.counters.onRequest();

        const snap = ctx.store.acquire();
        defer ctx.store.release(snap);
        const limits = snap.config.limits;

        if (!route.validPathEncoding(req.path)) {
            client.sendSimple(400, "Bad Request", "malformed path encoding\n", req.keep_alive, header_timeout);
            if (!req.keep_alive) return;
            continue :request_loop;
        }
        var host_buf: [256]u8 = undefined;
        const host = normalizeHost(req.host, &host_buf) orelse {
            client.sendSimple(400, "Bad Request", "invalid host\n", false, header_timeout);
            return;
        };

        var header_keys: [http1.max_headers]route.HeaderKey = undefined;
        for (req.headers, 0..) |header, index| header_keys[index] = .{ .name = header.name, .value = header.value };
        const route_id = snap.table.match(listener_index, .{ .host = host, .path = req.path, .headers = header_keys[0..req.headers.len] }) orelse {
            client.sendSimple(404, "Not Found", "no route\n", req.keep_alive, header_timeout);
            if (!req.keep_alive) return;
            continue :request_loop;
        };
        const selected_route = snap.config.routes[route_id];
        if (selected_route.redirect) |redirect| {
            const scheme = if (snap.config.listeners[listener_index].tls) "https" else "http";
            const location = std.fmt.allocPrint(ctx.allocator, "{s}://{s}{s}", .{ scheme, redirect.hostname, req.target }) catch {
                client.sendSimple(500, "Internal Server Error", "redirect allocation failed\n", false, header_timeout);
                return;
            };
            defer ctx.allocator.free(location);
            client.sendRedirect(redirect.status_code, location, req.keep_alive, header_timeout);
            _ = ctx.counters.onResponse(redirect.status_code);
            if (!req.keep_alive) return;
            continue :request_loop;
        }
        var request_header_arena = std.heap.ArenaAllocator.init(ctx.allocator);
        defer request_header_arena.deinit();
        const request_headers: []const http1.Header = if (selected_route.request_header_modifier) |modifier|
            http1.applyHeaderModifier(request_header_arena.allocator(), req.headers, modifier) catch {
                client.sendSimple(431, "Request Header Fields Too Large", "request header modifier exceeded limits\n", req.keep_alive, header_timeout);
                if (!req.keep_alive) return;
                continue :request_loop;
            }
        else
            req.headers;
        const upgrade_protocol = http1.upgradeProtocol(request_headers);
        snap.registry.tick(nowNs(io));
        selection.bind(ctx.allocator, snap.generation, snap.config.groups.len) catch {
            client.sendSimple(503, "Service Unavailable", "selection capacity\n", req.keep_alive, header_timeout);
            if (!req.keep_alive) return;
            continue :request_loop;
        };
        const ref: route.EndpointRef = switch (route.select(&selection, snap.config.groups, selected_route.backends, &snap.registry, nowNs(io))) {
            .endpoint => |ep| ep,
            .unavailable => {
                const status: u16 = if (selected_route.backends.len == 0) 500 else 503;
                client.sendSimple(status, if (status == 500) "Internal Server Error" else "Service Unavailable", "no eligible endpoint\n", req.keep_alive, header_timeout);
                if (!req.keep_alive) return;
                continue :request_loop;
            },
        };
        const group = snap.config.groups[ref.group];
        if (group.protocol == .h2c or group.protocol == .h2_tls) {
            client.sendSimple(502, "Bad Gateway", "HTTP/2 upstream is unavailable\n", false, header_timeout);
            return;
        }
        const endpoint = group.endpoints[ref.endpoint];
        const policy: ?tls.UpstreamPolicy = if (snap.tls_material.roots[ref.group]) |roots| .{
            .roots = roots,
            .name = group.server_name orelse endpoint.host,
        } else null;
        var key = upstream.keyFor(group.name, endpoint);
        if (policy != null) key = upstream.scopedToGeneration(key, snap.generation);

        // A stale idle socket may fail before any response. Retry safe requests
        // once on a fresh connection instead of marking the healthy endpoint failed.
        const idempotent = std.mem.eql(u8, req.method, "GET") or std.mem.eql(u8, req.method, "HEAD") or
            std.mem.eql(u8, req.method, "OPTIONS") or std.mem.eql(u8, req.method, "TRACE") or
            std.mem.eql(u8, req.method, "PUT") or std.mem.eql(u8, req.method, "DELETE");
        const retryable = idempotent and !req.chunked and req.content_length == null;
        var retry_remaining: u8 = if (retryable) 1 else 0;
        send_loop: while (true) {
            var maybe_conn: ?*upstream.Connection = null;
            var reusable = false;
            defer if (maybe_conn) |c| ctx.pools.release(key, c, reusable);
            var used_pooled = false;
            switch (ctx.pools.acquire(key)) {
                .connection => |c| {
                    maybe_conn = c;
                    used_pooled = true;
                },
                .capacity => {
                    client.sendSimple(503, "Service Unavailable", "upstream capacity\n", req.keep_alive, header_timeout);
                    if (!req.keep_alive) return;
                    continue :request_loop;
                },
                .dial => {
                    maybe_conn = upstream.dial(ctx.allocator, io, endpoint, limits.connect_timeout_ms, policy, linux) catch |err| {
                        ctx.pools.dialFailed(key);
                        snap.registry.markFailure(ref.group, ref.endpoint, nowNs(io));
                        _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                        if (err == error.Timeout) {
                            client.sendSimple(504, "Gateway Timeout", "upstream connect timeout\n", req.keep_alive, header_timeout);
                        } else {
                            client.sendSimple(502, "Bad Gateway", "upstream connect failed\n", req.keep_alive, header_timeout);
                        }
                        if (!req.keep_alive) return;
                        continue :request_loop;
                    };
                },
            }
            const conn = maybe_conn.?;
            var peer_buf: [64]u8 = undefined;
            const peer = peerText(stream, &peer_buf);
            http1.writeRequestHead(&conn.conn, req.method, req.target, request_headers, peer, if (client.transport == null) "http" else "https", upgrade_protocol, header_timeout) catch |err| {
                if (used_pooled and retry_remaining > 0 and err != error.Timeout) {
                    retry_remaining -= 1;
                    _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                    continue :send_loop;
                }
                upstreamFailed(ctx, snap, ref, &client, 502, "upstream write failed\n", header_timeout, !used_pooled);
                return;
            };

            if (req.chunked) {
                client.pumpChunked(&conn.conn, header_timeout) catch |err| {
                    upstreamFailed(ctx, snap, ref, &client, 502, "request body failed\n", header_timeout, !used_pooled and err == error.WriteFailed);
                    return;
                };
            } else if (req.content_length) |n| {
                client.pumpExact(&conn.conn, n, header_timeout) catch |err| {
                    upstreamFailed(ctx, snap, ref, &client, 502, "request body failed\n", header_timeout, !used_pooled and err == error.WriteFailed);
                    return;
                };
            }
            var resp: http1.Response = undefined;
            var response_started = false;
            while (true) {
                const response_timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(limits.stream_idle_timeout_ms), .clock = .awake } };
                resp = conn.conn.readResponse(response_timeout) catch |err| {
                    if (!response_started and used_pooled and retry_remaining > 0 and err != error.Timeout) {
                        retry_remaining -= 1;
                        _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                        continue :send_loop;
                    }
                    if (err == error.Timeout) {
                        upstreamFailed(ctx, snap, ref, &client, 504, "upstream timeout\n", header_timeout, !used_pooled);
                    } else {
                        upstreamFailed(ctx, snap, ref, &client, 502, "upstream response failed\n", header_timeout, !used_pooled);
                    }
                    return;
                };
                if (resp.status == 101) {
                    const response_upgrade = http1.upgradeProtocol(resp.headers);
                    if (upgrade_protocol == null or response_upgrade == null or !std.ascii.eqlIgnoreCase(upgrade_protocol.?, response_upgrade.?)) {
                        _ = ctx.counters.onResponse(502);
                        client.sendSimple(502, "Bad Gateway", "invalid upstream upgrade\n", false, header_timeout);
                        return;
                    }
                }
                var response_header_arena = std.heap.ArenaAllocator.init(ctx.allocator);
                const response_headers: []const http1.Header = if (selected_route.response_header_modifier) |modifier|
                    http1.applyHeaderModifier(response_header_arena.allocator(), resp.headers, modifier) catch {
                        response_header_arena.deinit();
                        upstreamFailed(ctx, snap, ref, &client, 502, "upstream header modifier exceeded limits\n", header_timeout, false);
                        return;
                    }
                else
                    resp.headers;
                http1.writeFilteredHead(&client, resp.status_line, response_headers, "", resp.upgrade, header_timeout) catch {
                    response_header_arena.deinit();
                    return;
                };
                response_header_arena.deinit();
                response_started = true;
                _ = ctx.counters.onResponse(resp.status);
                if (resp.status == 101) {
                    websocketPump(io, &client, &conn.conn, limits.stream_idle_timeout_ms);
                    return;
                }
                if (resp.status < 200) continue;
                break;
            }

            const bodyless = std.mem.eql(u8, req.method, "HEAD") or resp.status == 204 or resp.status == 304;
            if (!bodyless) {
                const body_timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(limits.stream_idle_timeout_ms), .clock = .awake } };
                if (resp.chunked) {
                    conn.conn.pumpChunked(&client, body_timeout) catch {
                        _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                        return;
                    };
                    reusable = resp.keep_alive;
                } else if (resp.content_length) |n| {
                    conn.conn.pumpExact(&client, n, body_timeout) catch {
                        _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                        return;
                    };
                    reusable = resp.keep_alive;
                } else {
                    conn.conn.pumpUntilClose(&client, body_timeout) catch {};
                    return;
                }
            } else {
                reusable = resp.keep_alive;
            }
            break;
        }
        if (!req.keep_alive) return;
    }
}

const H2Routes = struct {
    ctx: *Ctx,
    listener: usize,
    selection: route.SelectionState,
    selection_lock: Io.Mutex = .init,

    fn select(self: *H2Routes, snap: *config_store.Snapshot, id: route.RouteId) !route.Selection {
        const io = self.ctx.io;
        try self.selection_lock.lock(io);
        defer self.selection_lock.unlock(io);
        try self.selection.bind(self.ctx.allocator, snap.generation, snap.config.groups.len);
        const sample = nowNs(io);
        snap.registry.tick(sample);
        return route.select(&self.selection, snap.config.groups, snap.config.routes[id].backends, &snap.registry, sample);
    }

    fn handle(raw: *anyopaque, client: *http2.Stream) !void {
        const self: *H2Routes = @ptrCast(@alignCast(raw));
        const ctx = self.ctx;
        const io = ctx.io;
        const first = (try client.receiveHeaders(ms(ctx.header_timeout_ms))) orelse return;
        ctx.counters.onRequest();
        const fields = first.fields;
        const native = grpc.isGrpc(grpc.header(fields, "content-type") orelse "");
        if (!ctx.ready.load(.acquire)) return self.respond(client, native, 503, .unavailable);
        const method = grpc.header(fields, ":method") orelse "";
        const authority = grpc.header(fields, ":authority") orelse grpc.header(fields, "host") orelse "";
        const target = grpc.header(fields, ":path") orelse "";
        const path = target[0 .. std.mem.indexOfScalar(u8, target, '?') orelse target.len];
        var host_buf: [256]u8 = undefined;
        const host = normalizeHost(authority, &host_buf) orelse return self.respond(client, native, 400, .invalid_argument);
        if (!http1.isToken(method) or path.len == 0 or path[0] != '/' or !route.validPathEncoding(path) or std.mem.indexOfAny(u8, target, " \t\r\n") != null) {
            return self.respond(client, native, 400, .invalid_argument);
        }
        if (fields.len > http1.max_headers) return self.respond(client, native, 431, .resource_exhausted);
        var header_keys: [http1.max_headers]route.HeaderKey = undefined;
        for (fields, 0..) |header, index| header_keys[index] = .{ .name = header.name, .value = header.value };
        var request: route.RequestKey = .{ .host = host, .path = path, .headers = header_keys[0..fields.len] };
        var deadline_at: ?Io.Clock.Timestamp = null;
        if (native) {
            var rpc = std.mem.splitScalar(u8, path[1..], '/');
            const service = rpc.next() orelse return self.respond(client, true, 400, .invalid_argument);
            const procedure = rpc.next() orelse return self.respond(client, true, 400, .invalid_argument);
            if (!std.mem.eql(u8, method, "POST") or service.len == 0 or procedure.len == 0 or rpc.next() != null) {
                return self.respond(client, true, 400, .invalid_argument);
            }
            request.service = service;
            request.method = procedure;
            if (grpc.header(fields, "grpc-timeout")) |value| {
                deadline_at = grpc.deadline(value, client.opened_ns) catch return self.respond(client, true, 400, .invalid_argument);
            }
        }
        if (!ctx.running.load(.acquire)) return self.respond(client, native, 503, .unavailable);

        const snap = ctx.store.acquire();
        var pinned = true;
        defer if (pinned) ctx.store.release(snap);
        const limits = snap.config.limits;
        const id = snap.table.match(self.listener, request) orelse return self.respond(client, native, 404, .unimplemented);
        const selected_route = snap.config.routes[id];
        var modifier_arena: std.heap.ArenaAllocator = .init(ctx.allocator);
        defer modifier_arena.deinit();
        if (selected_route.redirect) |redirect| {
            const scheme = grpc.header(fields, ":scheme") orelse "http";
            const location = try std.fmt.allocPrint(modifier_arena.allocator(), "{s}://{s}{s}", .{ scheme, redirect.hostname, target });
            var status_buf: [3]u8 = undefined;
            const status = try std.fmt.bufPrint(&status_buf, "{d:0>3}", .{redirect.status_code});
            try client.sendHeaders(&.{ .{ .name = ":status", .value = status }, .{ .name = "location", .value = location } }, true);
            ctx.counters.onResponse(redirect.status_code);
            return;
        }
        const request_modifier = cloneHeaderModifier(modifier_arena.allocator(), selected_route.request_header_modifier) catch return self.respond(client, native, 503, .resource_exhausted);
        const response_modifier = cloneHeaderModifier(modifier_arena.allocator(), selected_route.response_header_modifier) catch return self.respond(client, native, 503, .resource_exhausted);
        const ref = switch (self.select(snap, id) catch return self.respond(client, native, 503, .resource_exhausted)) {
            .endpoint => |endpoint| endpoint,
            .unavailable => return self.respond(client, native, if (selected_route.backends.len == 0) 500 else 503, .unavailable),
        };
        const group = snap.config.groups[ref.group];
        const protocol = group.protocol;
        const h2_upstream = protocol == .h2c or protocol == .h2_tls;
        if (native and !h2_upstream) return self.respond(client, true, 502, .unavailable);
        const endpoint = group.endpoints[ref.endpoint];
        const policy: ?tls.UpstreamPolicy = if (snap.tls_material.roots[ref.group]) |roots| .{
            .roots = roots,
            .name = group.server_name orelse endpoint.host,
            .h2 = protocol == .h2_tls,
        } else null;
        var key = upstream.keyFor(group.name, endpoint);
        if (h2_upstream) key.endpoint = std.hash.Wyhash.hash(key.endpoint, "h2");
        if (policy != null) key = upstream.scopedToGeneration(key, snap.generation);

        var connect_ms = limits.connect_timeout_ms;
        if (deadline_at) |at| {
            const remaining = at.raw.nanoseconds - Io.Timestamp.now(io, .awake).nanoseconds;
            if (remaining <= 0) return self.respond(client, true, 504, .deadline_exceeded);
            connect_ms = @intCast(@min(connect_ms, @divTrunc(remaining + std.time.ns_per_ms - 1, std.time.ns_per_ms)));
        }
        if (client.isCanceled()) return;
        var peer_buf: [64]u8 = undefined;
        const peer = peerText(client.link.conn.stream, &peer_buf);
        const public_scheme = if (client.link.conn.transport == null) "http" else "https";
        var h2_lease: ?h2_sessions.Lease = null;
        defer if (h2_lease) |*lease| lease.release();

        if (h2_upstream) {
            switch (ctx.h2.acquire(key, endpoint, connect_ms, policy, limits.stream_idle_timeout_ms, client) catch |err| {
                if (err == error.Canceled or client.isCanceled()) return;
                snap.registry.markFailure(ref.group, ref.endpoint, nowNs(io));
                _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                if (err == error.Timeout and deadline_at != null) return self.respond(client, true, 504, .deadline_exceeded);
                return self.respond(client, native, if (err == error.Timeout) 504 else 502, .unavailable);
            }) {
                .lease => |lease| h2_lease = lease,
                .capacity => return self.respond(client, native, 503, .resource_exhausted),
            }
            if (client.isCanceled()) return;
            snap.registry.markSuccess(ref.group, ref.endpoint);
            ctx.store.release(snap);
            pinned = false;
            const status = grpc.forwardStream(
                client,
                h2_lease.?.stream,
                first,
                if (protocol == .h2_tls) "https" else "http",
                peer,
                public_scheme,
                limits.stream_idle_timeout_ms,
                deadline_at,
                native,
            ) catch |err| {
                if (err == error.Canceled or client.isCanceled()) return;
                _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                return self.respond(client, native, if (err == error.Timeout) 504 else 502, if (err == error.Timeout and deadline_at != null) .deadline_exceeded else .unavailable);
            };
            ctx.counters.onResponse(status);
            return;
        }

        const origin = switch (ctx.pools.acquire(key)) {
            .connection => |pooled| pooled,
            .capacity => return self.respond(client, native, 503, .resource_exhausted),
            .dial => upstream.dial(ctx.allocator, io, endpoint, connect_ms, policy, true) catch |err| {
                ctx.pools.dialFailed(key);
                if (err == error.Canceled or client.isCanceled()) return;
                snap.registry.markFailure(ref.group, ref.endpoint, nowNs(io));
                _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
                if (err == error.Timeout and deadline_at != null) return self.respond(client, true, 504, .deadline_exceeded);
                return self.respond(client, native, if (err == error.Timeout) 504 else 502, .unavailable);
            },
        };
        defer ctx.pools.release(key, origin, false);
        if (client.isCanceled()) return;
        snap.registry.markSuccess(ref.group, ref.endpoint);
        ctx.store.release(snap);
        pinned = false;

        const status = http2_http1.forward(client, &origin.conn, first, method, target, authority, peer, public_scheme, request_modifier, response_modifier, ms(limits.stream_idle_timeout_ms)) catch |err| {
            if (err == error.Canceled or client.isCanceled()) return;
            _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
            return self.respond(client, native, if (err == error.Timeout) 504 else 502, if (err == error.Timeout and deadline_at != null) .deadline_exceeded else .unavailable);
        };
        ctx.counters.onResponse(status);
    }

    fn respond(self: *H2Routes, stream: *http2.Stream, native: bool, status: u16, grpc_status: grpc.Status) !void {
        if (native) {
            try grpc.sendStatus(stream, grpc_status);
            self.ctx.counters.onResponse(200);
            return;
        }
        if (stream.hasSentHeaders()) {
            stream.reset(.internalError);
            return;
        }
        var buf: [3]u8 = undefined;
        const code = try std.fmt.bufPrint(&buf, "{d:0>3}", .{status});
        try stream.sendHeaders(&.{.{ .name = ":status", .value = code }}, true);
        self.ctx.counters.onResponse(status);
    }
};

fn cloneHeaderModifier(allocator: std.mem.Allocator, value: ?config.HeaderModifier) !?config.HeaderModifier {
    const modifier = value orelse return null;
    const add = try allocator.dupe(config.HeaderField, modifier.add);
    for (add, modifier.add) |*copy, field| {
        copy.name = try allocator.dupe(u8, field.name);
        copy.value = try allocator.dupe(u8, field.value);
    }
    const set = try allocator.dupe(config.HeaderField, modifier.set);
    for (set, modifier.set) |*copy, field| {
        copy.name = try allocator.dupe(u8, field.name);
        copy.value = try allocator.dupe(u8, field.value);
    }
    const remove = try allocator.alloc([]const u8, modifier.remove.len);
    for (remove, modifier.remove) |*copy, name| copy.* = try allocator.dupe(u8, name);
    return .{ .add = add, .set = set, .remove = remove };
}

fn serveHttp2(ctx: *Ctx, listener: usize, conn: *http1.Conn, idle_ms: u32) !void {
    var routes: H2Routes = .{
        .ctx = ctx,
        .listener = listener,
        .selection = try route.SelectionState.init(ctx.allocator, ctx.group_count),
    };
    defer routes.selection.deinit(ctx.allocator);
    var link: http2.Link = undefined;
    try link.init(ctx.allocator, conn, idle_ms, .{ .context = &routes, .run = H2Routes.handle });
    defer link.deinit();
    try link.start();
    var drain = try Io.concurrent(ctx.io, watchHttp2Drain, .{ ctx, &link });
    defer drain.cancel(ctx.io);
    link.readLoop();
}

fn watchHttp2Drain(ctx: *Ctx, link: *http2.Link) void {
    ctx.draining.wait(ctx.io) catch return;
    link.startDrain() catch {};
}

fn upstreamFailed(ctx: *Ctx, snap: *config_store.Snapshot, ref: route.EndpointRef, client: *http1.Conn, status: u16, body: []const u8, timeout: Io.Timeout, mark_failure: bool) void {
    if (mark_failure) snap.registry.markFailure(ref.group, ref.endpoint, nowNs(ctx.io));
    _ = ctx.counters.upstream_failures.fetchAdd(1, .monotonic);
    switch (status) {
        504 => client.sendSimple(504, "Gateway Timeout", body, false, timeout),
        else => client.sendSimple(502, "Bad Gateway", body, false, timeout),
    }
}

fn websocketPump(io: Io, client: *http1.Conn, origin: *http1.Conn, idle_ms: u32) void {
    const Pump = struct {
        src: *http1.Conn,
        dst: *http1.Conn,
        timeout: Io.Timeout,

        fn run(p: @This()) void {
            defer {
                p.src.stream.shutdown(p.src.io, .both) catch {};
                p.dst.stream.shutdown(p.dst.io, .both) catch {};
            }
            while (true) {
                const chunk = p.src.next(p.timeout) catch return;
                const bytes = chunk orelse return;
                p.dst.writeAll(&.{bytes}, p.timeout) catch return;
                p.src.consume(bytes.len);
            }
        }
    };
    const timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(idle_ms), .clock = .awake } };
    const up = Pump{ .src = client, .dst = origin, .timeout = timeout };
    const down = Pump{ .src = origin, .dst = client, .timeout = timeout };
    var down_task = Io.concurrent(io, Pump.run, .{down}) catch {
        Pump.run(down);
        return;
    };
    Pump.run(up);
    down_task.cancel(io);
}

fn normalizeHost(raw: []const u8, buf: *[256]u8) ?[]const u8 {
    var host = raw;
    if (host.len > 0 and host[0] == '[') {
        const close = std.mem.indexOfScalar(u8, host, ']') orelse return null;
        host = host[1..close];
    } else if (std.mem.lastIndexOfScalar(u8, host, ':')) |colon| {
        var numeric = host.len > colon + 1;
        for (host[colon + 1 ..]) |c| {
            if (c < '0' or c > '9') numeric = false;
        }
        if (numeric) host = host[0..colon];
    }
    while (host.len > 0 and host[host.len - 1] == '.') host = host[0 .. host.len - 1];
    if (host.len == 0 or host.len > buf.len) return null;
    for (host, 0..) |c, i| buf[i] = std.ascii.toLower(c);
    return buf[0..host.len];
}

fn peerText(stream: net.Stream, buf: *[64]u8) []const u8 {
    return switch (stream.socket.address) {
        .ip4 => |a| std.fmt.bufPrint(buf, "{d}.{d}.{d}.{d}", .{ a.bytes[0], a.bytes[1], a.bytes[2], a.bytes[3] }) catch "unknown",
        .ip6 => "unknown",
    };
}

fn nowNs(io: Io) u64 {
    const ns = Io.Timestamp.now(io, .awake).nanoseconds;
    return @intCast(@as(i64, @truncate(ns)));
}

fn ms(value: u32) Io.Timeout {
    return .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(value), .clock = .awake } };
}

const ControlListener = struct {
    tcp: ?net.Server = null,
    unix: ?struct { server: net.Server, path: []const u8 } = null,

    fn bind(io: Io, socket: []const u8) !ControlListener {
        if (std.mem.indexOfScalar(u8, socket, ':') != null) {
            const hp = config.parseHostPort(socket) catch return error.InvalidControlSocket;
            if (!config.isLoopbackHost(hp.host)) return error.NonLoopbackControlSocket;
            const address = net.IpAddress.parse(hp.host, hp.port) catch return error.InvalidControlSocket;
            return .{ .tcp = try address.listen(io, .{ .kernel_backlog = 8, .reuse_address = builtin.os.tag != .windows }) };
        }
        if (builtin.os.tag == .windows) return error.UnsupportedControlSocket;
        const address = net.UnixAddress.init(socket) catch return error.InvalidControlSocket;
        try removeStaleControlSocket(io, address, socket);
        return .{ .unix = .{ .server = try address.listen(io, .{ .kernel_backlog = 8 }), .path = socket } };
    }

    fn deinit(self: *ControlListener, io: Io) void {
        if (self.tcp) |*s| s.deinit(io);
        if (self.unix) |*u| {
            u.server.deinit(io);
            if (builtin.os.tag != .windows) std.Io.Dir.cwd().deleteFile(io, u.path) catch {};
        }
        self.* = undefined;
    }

    const Accepted = struct { stream: net.Stream, trusted: bool };

    fn accept(self: *ControlListener, io: Io) !Accepted {
        if (self.tcp) |*s| return .{ .stream = try s.accept(io), .trusted = false };
        if (self.unix) |*u| return .{ .stream = try u.server.accept(io), .trusted = true };
        return error.NoControlListener;
    }
};

fn removeStaleControlSocket(io: Io, address: net.UnixAddress, path: []const u8) !void {
    const stat = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    if (stat.kind != .unix_domain_socket) return error.ControlSocketPathOccupied;

    const existing = address.connect(io) catch |err| switch (err) {
        error.ConnectionRefused, error.FileNotFound => {
            try std.Io.Dir.cwd().deleteFile(io, path);
            return;
        },
        else => return err,
    };
    existing.close(io);
    return error.AddressInUse;
}

fn handleControl(ctx: *Ctx, stream: net.Stream, trusted: bool) Io.Cancelable!void {
    const io = ctx.io;
    defer stream.close(io);
    var conn = http1.Conn.init(io, stream);
    const timeout: Io.Timeout = .none;
    var line_buf: [256]u8 = undefined;
    var len: usize = 0;
    const command = blk: {
        while (len < line_buf.len) {
            const chunk = conn.next(timeout) catch return;
            const bytes = chunk orelse break;
            if (std.mem.indexOfScalar(u8, bytes, '\n')) |nl| {
                const take = @min(nl, line_buf.len - len);
                @memcpy(line_buf[len .. len + take], bytes[0..take]);
                len += take;
                conn.consume(nl + 1);
                break;
            }
            if (bytes.len > line_buf.len - len) return;
            @memcpy(line_buf[len .. len + bytes.len], bytes);
            len += bytes.len;
            conn.consume(bytes.len);
        }
        break :blk std.mem.trim(u8, line_buf[0..len], " \t\r");
    };

    var reply: [16 * 1024]u8 = undefined;
    var w = Io.Writer.fixed(&reply);
    if (std.mem.eql(u8, command, "reload")) {
        const active = ctx.store.status().active_generation;
        const next = active + 1;
        var cfg = loadConfig(ctx.allocator, io, ctx.config_path, ctx.managed) catch {
            const escaped = escapeJson(config.lastError());
            ctx.store.rejectInvalid(next, config.lastError());
            _ = ctx.counters.config_rejections.fetchAdd(1, .monotonic);
            w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"{s}\"}}\n", .{ next, escaped }) catch {};
            conn.writeAll(&.{w.buffered()}, timeout) catch {};
            return;
        };
        const candidate = config_store.Snapshot.create(ctx.allocator, io, cfg, next) catch |err| {
            cfg.deinit();
            ctx.store.rejectInvalid(next, @errorName(err));
            _ = ctx.counters.config_rejections.fetchAdd(1, .monotonic);
            w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"{s}\"}}\n", .{ next, @errorName(err) }) catch {};
            conn.writeAll(&.{w.buffered()}, timeout) catch {};
            return;
        };
        switch (ctx.store.apply(candidate)) {
            .applied => |g| w.print("{{\"ok\":true,\"generation\":{d}}}\n", .{g}) catch {},
            .duplicate => |g| {
                candidate.destroy(ctx.allocator);
                w.print("{{\"ok\":true,\"generation\":{d},\"duplicate\":true}}\n", .{g}) catch {};
            },
            .stale => |g| {
                candidate.destroy(ctx.allocator);
                w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"stale generation\"}}\n", .{g}) catch {};
            },
            .rejected => |r| {
                candidate.destroy(ctx.allocator);
                _ = ctx.counters.config_rejections.fetchAdd(1, .monotonic);
                w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"{s}\"}}\n", .{ r.active_generation, escapeJson(r.reason) }) catch {};
            },
        }
        conn.writeAll(&.{w.buffered()}, timeout) catch {};
    } else if (std.mem.startsWith(u8, command, "apply ")) {
        if (!ctx.managed or !trusted) {
            conn.writeAll(&.{"{\"ok\":false,\"error\":\"managed Unix socket required\"}\n"}, timeout) catch {};
            return;
        }
        if (ctx.applying.cmpxchgStrong(false, true, .acq_rel, .acquire) != null) {
            conn.writeAll(&.{"{\"ok\":false,\"error\":\"snapshot apply already in progress\"}\n"}, timeout) catch {};
            return;
        }
        defer ctx.applying.store(false, .release);
        var parts = std.mem.tokenizeScalar(u8, command, ' ');
        _ = parts.next();
        const generation_text = parts.next() orelse return;
        const length_text = parts.next() orelse return;
        if (parts.next() != null) return;
        const generation = std.fmt.parseInt(config_store.Generation, generation_text, 10) catch return;
        const length = std.fmt.parseInt(usize, length_text, 10) catch return;
        if (length == 0 or length > 1 << 20) {
            conn.writeAll(&.{"{\"ok\":false,\"error\":\"snapshot size invalid\"}\n"}, timeout) catch {};
            return;
        }
        const bytes = readControlPayload(ctx.allocator, &conn, length) catch return;
        defer ctx.allocator.free(bytes);
        defer std.crypto.secureZero(u8, bytes);
        var cfg = (if (ctx.managed) config.parseManaged(ctx.allocator, bytes) else config.parse(ctx.allocator, bytes)) catch {
            const reason = config.lastError();
            ctx.store.rejectInvalid(generation, reason);
            _ = ctx.counters.config_rejections.fetchAdd(1, .monotonic);
            w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"{s}\"}}\n", .{ generation, escapeJson(reason) }) catch {};
            conn.writeAll(&.{w.buffered()}, timeout) catch {};
            return;
        };
        const candidate = config_store.Snapshot.create(ctx.allocator, io, cfg, generation) catch |err| {
            cfg.deinit();
            ctx.store.rejectInvalid(generation, @errorName(err));
            _ = ctx.counters.config_rejections.fetchAdd(1, .monotonic);
            w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"{s}\"}}\n", .{ generation, @errorName(err) }) catch {};
            conn.writeAll(&.{w.buffered()}, timeout) catch {};
            return;
        };
        switch (ctx.store.apply(candidate)) {
            .applied => |g| {
                ctx.ready.store(true, .release);
                w.print("{{\"ok\":true,\"generation\":{d}}}\n", .{g}) catch {};
            },
            .duplicate => |g| {
                candidate.destroy(ctx.allocator);
                ctx.ready.store(true, .release);
                w.print("{{\"ok\":true,\"generation\":{d},\"duplicate\":true}}\n", .{g}) catch {};
            },
            .stale => |g| {
                candidate.destroy(ctx.allocator);
                w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"stale generation\"}}\n", .{g}) catch {};
            },
            .rejected => |r| {
                candidate.destroy(ctx.allocator);
                _ = ctx.counters.config_rejections.fetchAdd(1, .monotonic);
                w.print("{{\"ok\":false,\"generation\":{d},\"error\":\"{s}\"}}\n", .{ r.active_generation, escapeJson(r.reason) }) catch {};
            },
        }
        conn.writeAll(&.{w.buffered()}, timeout) catch {};
    } else if (std.mem.eql(u8, command, "status")) {
        const status = ctx.store.status();
        w.print("{{\"ok\":true,\"ready\":{s},\"generation\":{d},\"rejected\":{s},\"reason\":\"{s}\",\"listeners\":[", .{
            if (ctx.ready.load(.acquire)) "true" else "false",
            status.active_generation,
            if (status.rejected) "true" else "false",
            escapeJson(status.reason()),
        }) catch {};
        for (ctx.bound, 0..) |listener, index| {
            if (index != 0) w.writeByte(',') catch {};
            w.writeAll("{\"name\":") catch {};
            admin.writeJsonString(&w, listener.name) catch {};
            w.writeAll(",\"address\":") catch {};
            admin.writeJsonString(&w, listener.address) catch {};
            w.print(",\"tls\":{s},\"h2c\":{s}}}", .{ if (listener.tls) "true" else "false", if (listener.h2c) "true" else "false" }) catch {};
        }
        w.writeAll("]}\n") catch {};
        conn.writeAll(&.{w.buffered()}, timeout) catch {};
    } else if (std.mem.eql(u8, command, "shutdown")) {
        conn.writeAll(&.{"{\"ok\":true}\n"}, timeout) catch {};
        ctx.running.store(false, .release);
        ctx.shutdown.post(io);
    } else {
        conn.writeAll(&.{"{\"ok\":false,\"error\":\"unknown command\"}\n"}, timeout) catch {};
    }
}

fn readControlPayload(allocator: std.mem.Allocator, conn: *http1.Conn, length: usize) ![]u8 {
    const payload = try allocator.alloc(u8, length);
    errdefer allocator.free(payload);
    var offset: usize = 0;
    while (offset < length) {
        const chunk = try conn.next(.none) orelse return error.TruncatedControlPayload;
        const take = @min(chunk.len, length - offset);
        @memcpy(payload[offset .. offset + take], chunk[0..take]);
        conn.consume(take);
        offset += take;
    }
    return payload;
}

/// Escapes control-relevant characters for the bounded JSON replies above.
fn escapeJson(text: []const u8) []const u8 {
    const S = struct {
        threadlocal var buf: [512]u8 = undefined;
    };
    var w = Io.Writer.fixed(&S.buf);
    for (text) |c| {
        switch (c) {
            '"' => w.writeAll("\\\"") catch {},
            '\\' => w.writeAll("\\\\") catch {},
            '\n' => w.writeAll("\\n") catch {},
            '\r' => w.writeAll("\\r") catch {},
            0...8, 11, 12, 14...0x1f => w.print(" ", .{}) catch {},
            else => w.writeByte(c) catch {},
        }
    }
    return w.buffered();
}
