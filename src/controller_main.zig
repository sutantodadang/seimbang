//! Kubernetes controller process entry point.
const std = @import("std");
const controller = @import("seimbang").kube_controller;

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len == 2 and std.mem.eql(u8, args[1], "--help")) {
        std.debug.print("seimbang-controller --api-server URL --token-file FILE --ca-file FILE --gateway-class NAME --proxy-socket FILE --admin-address HOST:PORT [--probe-address HOST:PORT] [--gateway-addresses JSON]\n", .{});
        return;
    }
    try controller.run(init, .{
        .api_server = try flagValue(args, "--api-server"),
        .token_file = try flagValue(args, "--token-file"),
        .ca_file = try flagValue(args, "--ca-file"),
        .gateway_class = try flagValue(args, "--gateway-class"),
        .proxy_socket = try flagValue(args, "--proxy-socket"),
        .admin_address = try flagValue(args, "--admin-address"),
        .probe_address = flagValueOptional(args, "--probe-address") orelse "",
        .gateway_addresses = flagValueOptional(args, "--gateway-addresses") orelse "[]",
    });
}

fn flagValueOptional(args: []const []const u8, name: []const u8) ?[]const u8 {
    var index: usize = 1;
    while (index + 1 < args.len) : (index += 1) {
        if (std.mem.eql(u8, args[index], name)) return args[index + 1];
    }
    return null;
}

fn flagValue(args: []const []const u8, name: []const u8) ![]const u8 {
    var index: usize = 1;
    while (index + 1 < args.len) : (index += 1) {
        if (std.mem.eql(u8, args[index], name)) return args[index + 1];
    }
    std.debug.print("missing {s}\n", .{name});
    return error.MissingFlag;
}
