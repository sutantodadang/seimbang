//! Bounded, low-cardinality counters aggregated away from the request path.
const std = @import("std");

pub const Counters = struct {
    requests_total: std.atomic.Value(u64) = .init(0),
    responses_2xx: std.atomic.Value(u64) = .init(0),
    responses_3xx: std.atomic.Value(u64) = .init(0),
    responses_4xx: std.atomic.Value(u64) = .init(0),
    responses_5xx: std.atomic.Value(u64) = .init(0),
    accepted_connections: std.atomic.Value(u64) = .init(0),
    refused_connections: std.atomic.Value(u64) = .init(0),
    active_connections: std.atomic.Value(u64) = .init(0),
    upstream_failures: std.atomic.Value(u64) = .init(0),
    config_rejections: std.atomic.Value(u64) = .init(0),

    pub fn onRequest(self: *Counters) void {
        _ = self.requests_total.fetchAdd(1, .monotonic);
    }

    pub fn onResponse(self: *Counters, status: u16) void {
        const slot = switch (status / 100) {
            2 => &self.responses_2xx,
            3 => &self.responses_3xx,
            4 => &self.responses_4xx,
            else => &self.responses_5xx,
        };
        _ = slot.fetchAdd(1, .monotonic);
    }

    pub const Snapshot = struct {
        requests_total: u64,
        responses_2xx: u64,
        responses_3xx: u64,
        responses_4xx: u64,
        responses_5xx: u64,
        accepted_connections: u64,
        refused_connections: u64,
        active_connections: u64,
        upstream_failures: u64,
        config_rejections: u64,
    };

    pub fn snapshot(self: *const Counters) Snapshot {
        return .{
            .requests_total = self.requests_total.load(.monotonic),
            .responses_2xx = self.responses_2xx.load(.monotonic),
            .responses_3xx = self.responses_3xx.load(.monotonic),
            .responses_4xx = self.responses_4xx.load(.monotonic),
            .responses_5xx = self.responses_5xx.load(.monotonic),
            .accepted_connections = self.accepted_connections.load(.monotonic),
            .refused_connections = self.refused_connections.load(.monotonic),
            .active_connections = self.active_connections.load(.monotonic),
            .upstream_failures = self.upstream_failures.load(.monotonic),
            .config_rejections = self.config_rejections.load(.monotonic),
        };
    }
};
