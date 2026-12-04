//! Linux worker lifecycle and the HTTP/1.1 reverse-proxy path.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const builtin = @import("builtin");
const linux = builtin.os.tag == .linux;
const zio = if (linux) @import("zio") else void;
const config = @import("config.zig");
const config_store = @import("config_store.zig");
const route = @import("route.zig");
const health = @import("health.zig");
const http1 = @import("http1.zig");
const http2 = if (linux) @import("http2.zig") else struct {};
const grpc = if (linux) @import("grpc.zig") else struct {};
const http2_http1 = if (linux) @import("http2_http1.zig") else struct {};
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
    counters: *telemetry.Counters,
    config_path: []const u8,
    running: std.atomic.Value(bool) = .init(true),
    ready: std.atomic.Value(bool) = .init(false),
    active_connections: std.atomic.Value(u32) = .init(0),
    clients: Io.Group = .init,
    max_connections: u32,
    group_count: usize,
    header_timeout_ms: u32,
    bound: []const admin.BoundListener,
    shutdown: *Io.Semaphore,
    draining: Io.Event = .unset,
};

pub fn serve(init: std.process.Init, options: ServeOptions) !void {
    const gpa = init.gpa;

    var cfg = try loadConfig(gpa, init.io, options.config_path);
    const runtime = if (linux) zio.Runtime.init(gpa, .{ .executors = .exact(@intCast(cfg.workers)) }) catch |err| {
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
        bound.appendAssumeCapacity(.{ .name = name, .address = address_text });
        servers.appendAssumeCapacity(server);
    }

    var ready = std.atomic.Value(bool).init(!options.managed);
    var shutdown_sem: Io.Semaphore = .{ .permits = 0 };

    var ctx: Ctx = .{
        .allocator = gpa,
        .io = io,
        .store = &store,
        .pools = &pools,
        .counters = &counters,
        .config_path = options.config_path,
        .max_connections = snap.config.limits.max_connections,
        .group_count = snap.config.groups.len,
        .header_timeout_ms = snap.config.limits.header_timeout_ms,
        .bound = bound.items,
        .shutdown = &shutdown_sem,
    };

    var admin_state: admin.State = .{
        .store = &store,
        .counters = &counters,
        .bound = bound.items,
        .ready = &ready,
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

    var control: ?ControlListener = null;
    const control_path = if (snap.config.control) |c| try gpa.dupe(u8, c.socket) else null;
    defer if (control_path) |path| gpa.free(path);
    if (control_path) |path| {
        control = try ControlListener.bind(io, path);
        std.log.info("control socket {s}", .{path});
    }
    defer if (control) |*c| c.deinit(io);

    const worker_count = snap.config.workers;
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
    try listeners.concurrent(io, probeLoop, .{&ctx});
    ready.store(true, .release);
    if (control) |*listener| try listeners.concurrent(io, controlLoopThread, .{ listener, &ctx });
    std.log.info("thebalancer serving generation 1 on {d} listener(s)", .{bound.items.len});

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
    std.log.info("thebalancer stopped", .{});
}

fn loadConfig(gpa: std.mem.Allocator, io: Io, path: []const u8) !config.Config {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(1 << 20));
    defer gpa.free(bytes);
    return config.parse(gpa, bytes);
}

/// Bounded standalone active health checks. One thread probes endpoints that
/// opt in with `health.interval_ms`; passive failures still recover on their own.
fn probeLoop(ctx: *Ctx) void {
    const io = ctx.io;
    while (ctx.running.load(.acquire)) {
        const snap = ctx.store.acquire();
        var interval_ms: u32 = 0;
        for (snap.config.groups) |group| {
            if (group.health.interval_ms != 0 and
                (interval_ms == 0 or group.health.interval_ms < interval_ms))
            {
                interval_ms = group.health.interval_ms;
            }
        }
        if (interval_ms == 0) {
            ctx.store.release(snap);
            Io.sleep(io, Io.Duration.fromSeconds(1), .awake) catch return;
            continue;
        }
        for (snap.config.groups, 0..) |group, gi| {
            if (group.health.interval_ms == 0) continue;
            const h2_origin = group.protocol == .h2c or group.protocol == .h2_tls;
            if (h2_origin and !linux) continue;
            for (group.endpoints, 0..) |endpoint, ei| {
                if (!ctx.running.load(.acquire)) break;
                const policy: ?tls.UpstreamPolicy = if (snap.tls_material.roots[gi]) |roots| .{
                    .roots = roots,
                    .name = group.server_name orelse endpoint.host,
                    .h2 = group.protocol == .h2_tls,
                } else null;
                const healthy = if (linux and h2_origin)
                    probeGrpc(ctx, endpoint, group.health.grpc_service, interval_ms, policy)
                else
                    health.probeHttp(ctx.allocator, io, endpoint.host, endpoint.port, group.health.path, interval_ms, policy, linux);
                if (healthy) {
                    snap.registry.setConfigured(gi, ei, true);
                    snap.registry.markSuccess(gi, ei);
                } else {
                    snap.registry.setConfigured(gi, ei, false);
                    snap.registry.markFailure(gi, ei, nowNs(io));
                }
            }
        }
        ctx.store.release(snap);
        Io.sleep(io, Io.Duration.fromMilliseconds(interval_ms), .awake) catch return;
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
            refuse(io, stream);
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

fn controlClientThread(ctx: *Ctx, stream: net.Stream) void {
    handleControl(ctx, stream) catch {};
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

fn controlLoopThread(listener: *ControlListener, ctx: *Ctx) void {
    const io = ctx.io;
    while (ctx.running.load(.acquire)) {
        const stream = listener.accept(io) catch {
            if (!ctx.running.load(.acquire)) return;
            continue;
        };
        ctx.clients.concurrent(io, controlClientThread, .{ ctx, stream }) catch stream.close(io);
    }
}

fn refuse(io: Io, stream: net.Stream) void {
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
    var idle_ms = ctx.header_timeout_ms;
    {
        const snap = ctx.store.acquire();
        defer ctx.store.release(snap);
        h2_mode = snap.config.listeners[listener_index].h2c;
        idle_ms = snap.config.limits.stream_idle_timeout_ms;
        if (snap.config.listeners[listener_index].certificates.len != 0) {
            client.transport = tls.Transport.accept(ctx.allocator, io, stream, &snap.tls_material, listener_index, ms(snap.config.limits.header_timeout_ms)) catch return;
            h2_mode = client.transport.?.negotiated_h2;
        }
    }
    if (linux and h2_mode) {
        serveHttp2(ctx, listener_index, &client, idle_ms) catch {};
        return;
    }
    var selection = route.SelectionState.init(ctx.allocator, ctx.group_count) catch return;
    defer selection.deinit(ctx.allocator);

    while (ctx.running.load(.acquire)) {
        const header_timeout = ms(ctx.header_timeout_ms);

        const req = client.readRequest(header_timeout) catch |err| {
            switch (err) {
                error.Timeout => client.sendSimple(408, "Request Timeout", "request timeout\n", false, header_timeout),
                else => client.sendSimple(400, "Bad Request", "malformed request\n", false, header_timeout),
            }
            return;
        } orelse return;
        _ = ctx.counters.onRequest();

        const snap = ctx.store.acquire();
        defer ctx.store.release(snap);
        const limits = snap.config.limits;

        if (!route.validPathEncoding(req.path)) {
            client.sendSimple(400, "Bad Request", "malformed path encoding\n", req.keep_alive, header_timeout);
            if (!req.keep_alive) return;
            continue;
        }
        var host_buf: [256]u8 = undefined;
        const host = normalizeHost(req.host, &host_buf) orelse {
            client.sendSimple(400, "Bad Request", "invalid host\n", false, header_timeout);
            return;
        };

        const route_id = snap.table.match(listener_index, .{ .host = host, .path = req.path }) orelse {
            client.sendSimple(404, "Not Found", "no route\n", req.keep_alive, header_timeout);
            if (!req.keep_alive) return;
            continue;
        };
        const selected_route = snap.config.routes[route_id];
        snap.registry.tick(nowNs(io));
        selection.bind(ctx.allocator, snap.generation, snap.config.groups.len) catch {
            client.sendSimple(503, "Service Unavailable", "selection capacity\n", req.keep_alive, header_timeout);
            if (!req.keep_alive) return;
            continue;
        };
        const ref: route.EndpointRef = switch (route.select(&selection, snap.config.groups, selected_route.backends, &snap.registry, nowNs(io))) {
            .endpoint => |ep| ep,
            .unavailable => {
                client.sendSimple(503, "Service Unavailable", "no eligible endpoint\n", req.keep_alive, header_timeout);
                if (!req.keep_alive) return;
                continue;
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
        if (policy != null) key.endpoint = std.hash.Wyhash.hash(key.endpoint, std.mem.asBytes(&snap.generation));

        var maybe_conn: ?*upstream.Connection = null;
        var reusable = false;
        defer if (maybe_conn) |c| ctx.pools.release(key, c, reusable);
        switch (ctx.pools.acquire(key)) {
            .connection => |c| maybe_conn = c,
            .capacity => {
                client.sendSimple(503, "Service Unavailable", "upstream capacity\n", req.keep_alive, header_timeout);
                if (!req.keep_alive) return;
                continue;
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
                    continue;
                };
            },
        }
        const conn = maybe_conn.?;
        var peer_buf: [64]u8 = undefined;
        const peer = peerText(stream, &peer_buf);
        http1.writeRequestHead(&conn.conn, req.method, req.target, req.headers, peer, if (client.transport == null) "http" else "https", header_timeout) catch {
            upstreamFailed(ctx, snap, ref, &client, 502, "upstream write failed\n", header_timeout);
            return;
        };

        if (req.chunked) {
            client.pumpChunked(&conn.conn, header_timeout) catch {
                upstreamFailed(ctx, snap, ref, &client, 502, "request body failed\n", header_timeout);
                return;
            };
        } else if (req.content_length) |n| {
            client.pumpExact(&conn.conn, n, header_timeout) catch {
                upstreamFailed(ctx, snap, ref, &client, 502, "request body failed\n", header_timeout);
                return;
            };
        }
        var resp: http1.Response = undefined;
        while (true) {
            const response_timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(limits.stream_idle_timeout_ms), .clock = .awake } };
            resp = conn.conn.readResponse(response_timeout) catch |err| {
                if (err == error.Timeout) {
                    upstreamFailed(ctx, snap, ref, &client, 504, "upstream timeout\n", header_timeout);
                } else {
                    upstreamFailed(ctx, snap, ref, &client, 502, "upstream response failed\n", header_timeout);
                }
                return;
            };
            http1.writeFilteredHead(&client, resp.status_line, resp.headers, "", resp.upgrade, header_timeout) catch return;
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
        const method = grpc.header(fields, ":method") orelse "";
        const authority = grpc.header(fields, ":authority") orelse grpc.header(fields, "host") orelse "";
        const target = grpc.header(fields, ":path") orelse "";
        const path = target[0 .. std.mem.indexOfScalar(u8, target, '?') orelse target.len];
        var host_buf: [256]u8 = undefined;
        const host = normalizeHost(authority, &host_buf) orelse return self.respond(client, native, 400, .invalid_argument);
        if (!http1.isToken(method) or path.len == 0 or path[0] != '/' or !route.validPathEncoding(path) or std.mem.indexOfAny(u8, target, " \t\r\n") != null) {
            return self.respond(client, native, 400, .invalid_argument);
        }
        var request: route.RequestKey = .{ .host = host, .path = path };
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
        const ref = switch (self.select(snap, id) catch return self.respond(client, native, 503, .resource_exhausted)) {
            .endpoint => |endpoint| endpoint,
            .unavailable => return self.respond(client, native, 503, .unavailable),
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
        if (policy != null) key.endpoint = std.hash.Wyhash.hash(key.endpoint, std.mem.asBytes(&snap.generation));

        var connect_ms = limits.connect_timeout_ms;
        if (deadline_at) |at| {
            const remaining = at.raw.nanoseconds - Io.Timestamp.now(io, .awake).nanoseconds;
            if (remaining <= 0) return self.respond(client, true, 504, .deadline_exceeded);
            connect_ms = @intCast(@min(connect_ms, @divTrunc(remaining + std.time.ns_per_ms - 1, std.time.ns_per_ms)));
        }
        if (client.isCanceled()) return;
        const origin = switch (ctx.pools.acquire(key)) {
            .connection => |pooled| pooled,
            .capacity => return self.respond(client, native, 503, .resource_exhausted),
            .dial => dialHttp2(ctx, client, endpoint, connect_ms, policy) catch |err| {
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

        var peer_buf: [64]u8 = undefined;
        const peer = peerText(client.link.conn.stream, &peer_buf);
        const public_scheme = if (client.link.conn.transport == null) "http" else "https";
        const status = (if (h2_upstream)
            grpc.forward(client, &origin.conn, first, if (protocol == .h2_tls) "https" else "http", peer, public_scheme, limits.stream_idle_timeout_ms, deadline_at, native)
        else
            http2_http1.forward(client, &origin.conn, first, method, target, authority, peer, public_scheme, ms(limits.stream_idle_timeout_ms))) catch |err| {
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

fn dialHttp2(ctx: *Ctx, client: *http2.Stream, endpoint: config.Endpoint, timeout_ms: u32, policy: ?tls.UpstreamPolicy) !*upstream.Connection {
    const Result = union(enum) { connected: anyerror!*upstream.Connection, disconnected: Io.Cancelable!void };
    var results: [2]Result = undefined;
    var select = Io.Select(Result).init(ctx.io, &results);
    defer while (select.cancel()) |result| switch (result) {
        .connected => |opened| if (opened) |conn| {
            conn.conn.close();
            ctx.allocator.destroy(conn);
        } else |_| {},
        .disconnected => {},
    };
    try select.concurrent(.disconnected, http2.Stream.waitForCancel, .{client});
    try select.concurrent(.connected, upstream.dial, .{ ctx.allocator, ctx.io, endpoint, timeout_ms, policy, true });
    return switch (try select.await()) {
        .connected => |result| result,
        .disconnected => error.Canceled,
    };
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

fn upstreamFailed(ctx: *Ctx, snap: *config_store.Snapshot, ref: route.EndpointRef, client: *http1.Conn, status: u16, body: []const u8, timeout: Io.Timeout) void {
    snap.registry.markFailure(ref.group, ref.endpoint, nowNs(ctx.io));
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

    fn accept(self: *ControlListener, io: Io) !net.Stream {
        if (self.tcp) |*s| return s.accept(io);
        if (self.unix) |*u| return u.server.accept(io);
        return error.NoControlListener;
    }
};

fn handleControl(ctx: *Ctx, stream: net.Stream) Io.Cancelable!void {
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

    var reply: [2048]u8 = undefined;
    var w = Io.Writer.fixed(&reply);
    if (std.mem.eql(u8, command, "reload")) {
        const active = ctx.store.status().active_generation;
        const next = active + 1;
        var cfg = loadConfig(ctx.allocator, io, ctx.config_path) catch {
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
    } else if (std.mem.eql(u8, command, "status")) {
        const status = ctx.store.status();
        w.print("{{\"ok\":true,\"generation\":{d},\"rejected\":{s},\"reason\":\"{s}\"}}\n", .{
            status.active_generation,
            if (status.rejected) "true" else "false",
            escapeJson(status.reason()),
        }) catch {};
        conn.writeAll(&.{w.buffered()}, timeout) catch {};
    } else if (std.mem.eql(u8, command, "shutdown")) {
        conn.writeAll(&.{"{\"ok\":true}\n"}, timeout) catch {};
        ctx.running.store(false, .release);
        ctx.shutdown.post(io);
    } else {
        conn.writeAll(&.{"{\"ok\":false,\"error\":\"unknown command\"}\n"}, timeout) catch {};
    }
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
