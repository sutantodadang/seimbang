//! Read-only admin listener: readiness, metrics, status JSON, and the dashboard.
const std = @import("std");
const Io = std.Io;
const config_store = @import("config_store.zig");
const telemetry = @import("telemetry.zig");
const http1 = @import("http1.zig");

pub const BoundListener = struct {
    name: []const u8,
    address: []const u8,
};

pub const State = struct {
    store: *config_store.Store,
    counters: *telemetry.Counters,
    bound: []const BoundListener,
    ready: *std.atomic.Value(bool),
    pools: ?*anyopaque = null,
};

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
        \\# HELP thebalancer_requests_total HTTP requests handled.
        \\# TYPE thebalancer_requests_total counter
        \\# HELP thebalancer_responses_total Responses by status class.
        \\# TYPE thebalancer_responses_total counter
        \\# HELP thebalancer_connections_total Accepted client connections.
        \\# TYPE thebalancer_connections_total counter
        \\# HELP thebalancer_active_connections Client connections currently open.
        \\# TYPE thebalancer_active_connections gauge
        \\# HELP thebalancer_upstream_failures_total Upstream connect or response failures.
        \\# TYPE thebalancer_upstream_failures_total counter
        \\# HELP thebalancer_config_generation Active configuration generation.
        \\# TYPE thebalancer_config_generation gauge
        \\# HELP thebalancer_config_rejections_total Rejected configuration updates.
        \\# TYPE thebalancer_config_rejections_total counter
        \\# HELP thebalancer_ready Whether the proxy can serve its active generation.
        \\# TYPE thebalancer_ready gauge
        \\
    );
    try w.print("thebalancer_requests_total {d}\n", .{s.requests_total});
    try w.print("thebalancer_responses_total{{class=\"2xx\"}} {d}\n", .{s.responses_2xx});
    try w.print("thebalancer_responses_total{{class=\"3xx\"}} {d}\n", .{s.responses_3xx});
    try w.print("thebalancer_responses_total{{class=\"4xx\"}} {d}\n", .{s.responses_4xx});
    try w.print("thebalancer_responses_total{{class=\"5xx\"}} {d}\n", .{s.responses_5xx});
    try w.print("thebalancer_connections_total {d}\n", .{s.accepted_connections});
    try w.print("thebalancer_connections_refused_total {d}\n", .{s.refused_connections});
    try w.print("thebalancer_active_connections {d}\n", .{s.active_connections});
    try w.print("thebalancer_upstream_failures_total {d}\n", .{s.upstream_failures});
    try w.print("thebalancer_config_generation {d}\n", .{status.active_generation});
    try w.print("thebalancer_config_rejections_total {d}\n", .{s.config_rejections});
    try w.print("thebalancer_ready {d}\n", .{@intFromBool(state.ready.load(.acquire))});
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
        try w.writeAll("}");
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

pub const dashboard_html =
    \\<!doctype html>
    \\<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    \\<title>TheBalancer</title><style>
    \\body{font:16px/1.5 system-ui,sans-serif;margin:0;background:#0f1115;color:#e6e8ee}
    \\main{max-width:56rem;margin:0 auto;padding:1.5rem}
    \\h1{font-size:1.4rem;margin:0 0 1rem}h2{font-size:1rem;margin:1.5rem 0 .5rem;color:#9aa3b2}
    \\.row{display:flex;gap:.75rem;flex-wrap:wrap}
    \\.card{background:#171a21;border:1px solid #262b36;border-radius:.6rem;padding:.9rem;flex:1 1 12rem}
    \\.ok{color:#5fd38d}.bad{color:#ff7a7a}.muted{color:#9aa3b2}
    \\table{width:100%;border-collapse:collapse}td,th{text-align:left;padding:.4rem;border-bottom:1px solid #262b36}
    \\:focus-visible{outline:2px solid #7aa2ff;outline-offset:2px}
    \\</style></head><body><main>
    \\<h1>TheBalancer</h1>
    \\<div class="row"><div class="card">State <strong id="ready" class="muted">loading</strong></div>
    \\<div class="card">Generation <strong id="generation">-</strong></div>
    \\<div class="card">Active connections <strong id="active">-</strong></div></div>
    \\<h2>Last rejection</h2><p id="rejection" class="muted">none</p>
    \\<h2>Routes</h2><table><thead><tr><th>Listener</th><th>Host</th><th>Prefix</th></tr></thead><tbody id="routes"></tbody></table>
    \\<h2>Endpoints</h2><table><thead><tr><th>Group</th><th>Endpoint</th><th>Eligible</th></tr></thead><tbody id="endpoints"></tbody></table>
    \\<script src="/dashboard.js"></script></main></body></html>
;
pub const dashboard_js =
    \\const $ = (id) => document.getElementById(id);
    \\function cell(row, text, cls) { const td = document.createElement("td"); td.textContent = text; if (cls) td.className = cls; row.appendChild(td); }
    \\async function refresh() {
    \\  try {
    \\    const res = await fetch("/api/v1/status", { cache: "no-store" });
    \\    const s = await res.json();
    \\    $("ready").textContent = s.ready ? "ready" : "not ready";
    \\    $("ready").className = s.ready ? "ok" : "bad";
    \\    $("generation").textContent = s.generation;
    \\    $("active").textContent = s.connections.active;
    \\    $("rejection").textContent = s.rejected ? `${s.rejected.error} (generation ${s.rejected.generation ?? "?"})` : "none";
    \\    $("rejection").className = s.rejected ? "bad" : "muted";
    \\    $("routes").replaceChildren(...s.routes.map(r => { const tr = document.createElement("tr"); cell(tr, r.listener); cell(tr, r.host); cell(tr, r.path_prefix); return tr; }));
    \\    $("endpoints").replaceChildren(...s.endpoints.map(e => { const tr = document.createElement("tr"); cell(tr, e.group); cell(tr, e.endpoint); cell(tr, e.eligible ? "yes" : "no", e.eligible ? "ok" : "bad"); return tr; }));
    \\  } catch (err) {
    \\    $("ready").textContent = "unreachable"; $("ready").className = "bad";
    \\  }
    \\}
    \\refresh(); setInterval(refresh, 5000);
;
