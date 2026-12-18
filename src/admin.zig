//! Read-only admin listener: readiness, metrics, status JSON, and the dashboard.
const std = @import("std");
const Io = std.Io;
const config_store = @import("config_store.zig");
const telemetry = @import("telemetry.zig");
const upstream = @import("upstream.zig");
const http1 = @import("http1.zig");

pub const BoundListener = struct {
    name: []const u8,
    address: []const u8,
    tls: bool = false,
    h2c: bool = false,
};

pub const State = struct {
    store: *config_store.Store,
    counters: *telemetry.Counters,
    bound: []const BoundListener,
    ready: *std.atomic.Value(bool),
    pools: ?*upstream.Pools = null,
};

pub fn handleProbeConnection(io: Io, stream: Io.net.Stream, ready: *std.atomic.Value(bool)) Io.Cancelable!void {
    defer stream.close(io);
    var conn = http1.Conn.init(io, stream);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromSeconds(5), .clock = .awake } };
    const req = conn.readRequest(timeout) catch {
        conn.sendSimple(400, "Bad Request", "bad request\n", false, timeout);
        return;
    } orelse return;
    if (!std.mem.eql(u8, req.method, "GET") and !std.mem.eql(u8, req.method, "HEAD")) {
        conn.sendSimple(405, "Method Not Allowed", "probe only\n", false, timeout);
    } else if (std.mem.eql(u8, req.path, "/livez")) {
        send(&conn, "200 OK", "text/plain", "ok\n", timeout) catch return;
    } else if (std.mem.eql(u8, req.path, "/readyz")) {
        if (ready.load(.acquire)) {
            send(&conn, "200 OK", "text/plain", "ready\n", timeout) catch return;
        } else {
            send(&conn, "503 Service Unavailable", "text/plain", "not ready\n", timeout) catch return;
        }
    } else {
        conn.sendSimple(404, "Not Found", "not found\n", false, timeout);
    }
}

pub fn handleConnection(io: Io, stream: Io.net.Stream, state: *State) Io.Cancelable!void {
    defer stream.close(io);
    var conn = http1.Conn.init(io, stream);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromSeconds(5), .clock = .awake } };
    const req = conn.readRequest(timeout) catch {
        conn.sendSimple(400, "Bad Request", "bad request\n", false, timeout);
        return;
    } orelse return;
    if (!std.mem.eql(u8, req.method, "GET") and !std.mem.eql(u8, req.method, "HEAD")) {
        conn.sendSimple(405, "Method Not Allowed", "read-only\n", false, timeout);
        return;
    }

    if (std.mem.eql(u8, req.path, "/livez")) {
        send(&conn, "200 OK", "text/plain", "ok\n", timeout) catch return;
    } else if (std.mem.eql(u8, req.path, "/readyz")) {
        if (state.ready.load(.acquire)) {
            send(&conn, "200 OK", "text/plain", "ready\n", timeout) catch return;
        } else {
            send(&conn, "503 Service Unavailable", "text/plain", "not ready\n", timeout) catch return;
        }
    } else if (std.mem.eql(u8, req.path, "/metrics")) {
        var buf: [4096]u8 = undefined;
        var w = Io.Writer.fixed(&buf);
        writeMetrics(&w, state) catch return;
        send(&conn, "200 OK", "text/plain; version=0.0.4", w.buffered(), timeout) catch return;
    } else if (std.mem.eql(u8, req.path, "/api/v1/status")) {
        var buf: [8192]u8 = undefined;
        var w = Io.Writer.fixed(&buf);
        writeStatus(&w, state) catch return;
        send(&conn, "200 OK", "application/json", w.buffered(), timeout) catch return;
    } else if (std.mem.eql(u8, req.path, "/") or std.mem.eql(u8, req.path, "/index.html")) {
        send(&conn, "200 OK", "text/html; charset=utf-8", dashboard_html, timeout) catch return;
    } else if (std.mem.eql(u8, req.path, "/dashboard.js")) {
        send(&conn, "200 OK", "text/javascript; charset=utf-8", dashboard_js, timeout) catch return;
    } else if (std.mem.eql(u8, req.path, "/dashboard.css")) {
        send(&conn, "200 OK", "text/css; charset=utf-8", dashboard_css, timeout) catch return;
    } else {
        conn.sendSimple(404, "Not Found", "not found\n", false, timeout);
    }
}

fn send(conn: *http1.Conn, status: []const u8, content_type: []const u8, body: []const u8, timeout: Io.Timeout) !void {
    var head_buf: [256]u8 = undefined;
    const head = try std.fmt.bufPrint(&head_buf, "HTTP/1.1 {s}\r\nContent-Type: {s}\r\nContent-Length: {d}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'self'; script-src 'self'\r\nConnection: close\r\n\r\n", .{ status, content_type, body.len });
    conn.writeAll(&.{ head, body }, timeout) catch {};
}

pub fn writeMetrics(w: *Io.Writer, state: *State) !void {
    const s = state.counters.snapshot();
    const status = state.store.status();
    try w.writeAll(
        \\# HELP seimbang_requests_total HTTP requests handled.
        \\# TYPE seimbang_requests_total counter
        \\# HELP seimbang_responses_total Responses by status class.
        \\# TYPE seimbang_responses_total counter
        \\# HELP seimbang_connections_total Accepted client connections.
        \\# TYPE seimbang_connections_total counter
        \\# HELP seimbang_connections_refused_total Connections refused by admission limits.
        \\# TYPE seimbang_connections_refused_total counter
        \\# HELP seimbang_active_connections Client connections currently open.
        \\# TYPE seimbang_active_connections gauge
        \\# HELP seimbang_upstream_failures_total Upstream connect or response failures.
        \\# TYPE seimbang_upstream_failures_total counter
        \\# HELP seimbang_config_generation Active configuration generation.
        \\# TYPE seimbang_config_generation gauge
        \\# HELP seimbang_config_rejections_total Rejected configuration updates.
        \\# TYPE seimbang_config_rejections_total counter
        \\# HELP seimbang_ready Whether the proxy can serve its active generation.
        \\# TYPE seimbang_ready gauge
        \\# HELP seimbang_upstream_pool_acquisitions_total Upstream pool acquisitions.
        \\# TYPE seimbang_upstream_pool_acquisitions_total counter
        \\# HELP seimbang_upstream_pool_lock_wait_seconds_total Total upstream pool lock wait time.
        \\# TYPE seimbang_upstream_pool_lock_wait_seconds_total counter
        \\# HELP seimbang_upstream_pool_scanned_pools_total Upstream pools scanned during expiry sweeps.
        \\# TYPE seimbang_upstream_pool_scanned_pools_total counter
        \\# HELP seimbang_upstream_pool_idle_hits_total Reused idle upstream connections.
        \\# TYPE seimbang_upstream_pool_idle_hits_total counter
        \\# HELP seimbang_upstream_pool_dials_total Upstream dial reservations.
        \\# TYPE seimbang_upstream_pool_dials_total counter
        \\# HELP seimbang_upstream_pool_dial_failures_total Failed upstream dial reservations.
        \\# TYPE seimbang_upstream_pool_dial_failures_total counter
        \\# HELP seimbang_upstream_pool_capacity_rejections_total Refused upstream acquisitions at capacity.
        \\# TYPE seimbang_upstream_pool_capacity_rejections_total counter
        \\# HELP seimbang_upstream_pool_expired_idle_total Expired idle upstream connections reclaimed.
        \\# TYPE seimbang_upstream_pool_expired_idle_total counter
        \\# HELP seimbang_upstream_pool_endpoints Indexed upstream endpoint pools.
        \\# TYPE seimbang_upstream_pool_endpoints gauge
        \\# HELP seimbang_upstream_pool_idle_connections Idle upstream connections held in pools.
        \\# TYPE seimbang_upstream_pool_idle_connections gauge
        \\# HELP seimbang_upstream_pool_open_connections Open upstream connections across pools.
        \\# TYPE seimbang_upstream_pool_open_connections gauge
        \\
    );
    try w.print("seimbang_requests_total {d}\n", .{s.requests_total});
    try w.print("seimbang_responses_total{{class=\"2xx\"}} {d}\n", .{s.responses_2xx});
    try w.print("seimbang_responses_total{{class=\"3xx\"}} {d}\n", .{s.responses_3xx});
    try w.print("seimbang_responses_total{{class=\"4xx\"}} {d}\n", .{s.responses_4xx});
    try w.print("seimbang_responses_total{{class=\"5xx\"}} {d}\n", .{s.responses_5xx});
    try w.print("seimbang_connections_total {d}\n", .{s.accepted_connections});
    try w.print("seimbang_connections_refused_total {d}\n", .{s.refused_connections});
    try w.print("seimbang_active_connections {d}\n", .{s.active_connections});
    try w.print("seimbang_upstream_failures_total {d}\n", .{s.upstream_failures});
    try w.print("seimbang_config_generation {d}\n", .{status.active_generation});
    try w.print("seimbang_config_rejections_total {d}\n", .{s.config_rejections});
    try w.print("seimbang_ready {d}\n", .{@intFromBool(state.ready.load(.acquire))});
    if (state.pools) |pools| {
        const p = pools.stats();
        try w.print(
            \\seimbang_upstream_pool_acquisitions_total {d}
            \\seimbang_upstream_pool_lock_wait_seconds_total {d:.6}
            \\seimbang_upstream_pool_scanned_pools_total {d}
            \\seimbang_upstream_pool_idle_hits_total {d}
            \\seimbang_upstream_pool_dials_total {d}
            \\seimbang_upstream_pool_dial_failures_total {d}
            \\seimbang_upstream_pool_capacity_rejections_total {d}
            \\seimbang_upstream_pool_expired_idle_total {d}
            \\seimbang_upstream_pool_endpoints {d}
            \\seimbang_upstream_pool_idle_connections {d}
            \\seimbang_upstream_pool_open_connections {d}
            \\
        , .{
            p.acquisitions,
            @as(f64, @floatFromInt(p.lock_wait_ns)) / @as(f64, std.time.ns_per_s),
            p.scanned_pools,
            p.idle_hits,
            p.dials,
            p.dial_failures,
            p.capacity_rejections,
            p.expired_idle,
            p.endpoint_pools,
            p.idle_connections,
            p.open_connections,
        });
    }
}

pub fn writeStatus(w: *Io.Writer, state: *State) !void {
    const status = state.store.status();
    const s = state.counters.snapshot();
    try w.print("{{\"ready\":{s},\"generation\":{d},\"rejected\":", .{
        if (state.ready.load(.acquire)) "true" else "false",
        status.active_generation,
    });
    if (status.rejected) {
        try w.print("{{\"generation\":", .{});
        if (status.rejected_generation) |g| try w.print("{d}", .{g}) else try w.writeAll("null");
        try w.writeAll(",\"error\":");
        try writeJsonString(w, status.reason());
        try w.writeAll("}");
    } else {
        try w.writeAll("null");
    }
    const snap = state.store.acquire();
    defer state.store.release(snap);
    try w.writeAll(",\"listeners\":[");
    for (state.bound, 0..) |l, i| {
        if (i > 0) try w.writeAll(",");
        try w.writeAll("{\"name\":");
        try writeJsonString(w, l.name);
        try w.writeAll(",\"address\":");
        try writeJsonString(w, l.address);
        try w.print(",\"tls\":{s},\"h2c\":{s}}}", .{ if (l.tls) "true" else "false", if (l.h2c) "true" else "false" });
    }
    try w.writeAll("],\"routes\":[");
    for (snap.config.routes, 0..) |r, i| {
        if (i > 0) try w.writeAll(",");
        try w.writeAll("{\"listener\":");
        try writeJsonString(w, r.listener);
        try w.writeAll(",\"host\":");
        try writeJsonString(w, r.host);
        try w.writeAll(",\"path_prefix\":");
        try writeJsonString(w, r.path_prefix);
        try w.writeAll("}");
    }
    try w.writeAll("],\"endpoints\":[");
    for (snap.config.groups, 0..) |g, gi| {
        for (g.endpoints, 0..) |ep, ei| {
            if (gi > 0 or ei > 0) try w.writeAll(",");
            try w.writeAll("{\"group\":");
            try writeJsonString(w, g.name);
            try w.print(",\"endpoint\":\"{s}:{d}\",\"eligible\":{s}}}", .{
                ep.host, ep.port, if (snap.registry.eligibleEndpoint(gi, ei)) "true" else "false",
            });
        }
    }
    try w.print("],\"connections\":{{\"active\":{d},\"accepted\":{d},\"refused\":{d}}}}}\n", .{
        s.active_connections, s.accepted_connections, s.refused_connections,
    });
}

pub fn writeJsonString(w: *Io.Writer, value: []const u8) !void {
    try w.writeByte('"');
    for (value) |c| {
        switch (c) {
            '"' => try w.writeAll("\\\""),
            '\\' => try w.writeAll("\\\\"),
            '\n' => try w.writeAll("\\n"),
            '\r' => try w.writeAll("\\r"),
            '\t' => try w.writeAll("\\t"),
            0...8, 11, 12, 14...0x1f => try w.print("\\u{x:0>4}", .{c}),
            else => try w.writeByte(c),
        }
    }
    try w.writeByte('"');
}

pub const dashboard_html = @embedFile("ui/index.html");
pub const dashboard_js = @embedFile("ui/dashboard.js");
pub const dashboard_css = @embedFile("ui/dashboard.css");
