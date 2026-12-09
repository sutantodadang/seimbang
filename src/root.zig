//! Public module surface for seimbang.
const std = @import("std");
const builtin = @import("builtin");

pub const config = @import("config.zig");
pub const config_store = @import("config_store.zig");
pub const route = @import("route.zig");
pub const health = @import("health.zig");
pub const http1 = @import("http1.zig");
pub const upstream = @import("upstream.zig");
pub const netutil = @import("netutil.zig");
pub const tls = @import("tls.zig");
pub const proxy = @import("proxy.zig");
pub const admin = @import("admin.zig");
pub const telemetry = @import("telemetry.zig");
pub const kube_client = if (builtin.os.tag == .linux) @import("kube_client.zig") else struct {};
pub const kube_translate = @import("kube_translate.zig");
pub const kube_controller = if (builtin.os.tag == .linux) @import("kube_controller.zig") else struct {};

pub fn add(a: i32, b: i32) i32 {
    return a + b;
}

test {
    _ = config;
    _ = config_store;
    _ = route;
    _ = health;
    _ = http1;
    _ = upstream;
    _ = netutil;
    _ = admin;
    _ = telemetry;
    _ = kube_translate;
    if (builtin.os.tag == .linux) _ = kube_controller;
}

test "basic add functionality" {
    try std.testing.expect(add(3, 7) == 10);
}
