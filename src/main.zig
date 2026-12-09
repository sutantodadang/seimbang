//! seimbang standalone command line.
const std = @import("std");
const Io = std.Io;
const seimbang = @import("seimbang");

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const gpa = init.gpa;
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);

    if (args.len < 2) {
        usage();
        return error.Usage;
    }
    const command = args[1];
    if (std.mem.eql(u8, command, "check")) {
        const path = try flagValue(args, "--config");
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(1 << 20));
        defer gpa.free(bytes);
        var cfg = try seimbang.config.parse(gpa, bytes);
        defer cfg.deinit();
        var certs = try seimbang.tls.Material.prepare(gpa, io, &cfg);
        defer certs.deinit();
        std.debug.print("configuration ok: {d} listener(s), {d} route(s), {d} backend group(s)\n", .{
            cfg.listeners.len, cfg.routes.len, cfg.groups.len,
        });
    } else if (std.mem.eql(u8, command, "serve")) {
        const path = try flagValue(args, "--config");
        try seimbang.proxy.serve(init, .{ .config_path = path, .managed = hasFlag(args, "--managed") });
    } else if (std.mem.eql(u8, command, "reload")) {
        const socket = try flagValue(args, "--socket");
        try control(io, gpa, socket, "reload");
    } else if (std.mem.eql(u8, command, "status")) {
        const socket = try flagValue(args, "--socket");
        try control(io, gpa, socket, "status");
    } else if (std.mem.eql(u8, command, "shutdown")) {
        const socket = try flagValue(args, "--socket");
        try control(io, gpa, socket, "shutdown");
    } else if (std.mem.eql(u8, command, "apply")) {
        const socket = try flagValue(args, "--socket");
        const generation = try std.fmt.parseInt(u64, try flagValue(args, "--generation"), 10);
        const path = try flagValue(args, "--config");
        try apply(io, gpa, socket, generation, path);
    } else {
        usage();
        return error.Usage;
    }
}

fn usage() void {
    std.debug.print(
        \\usage:
        \\  seimbang check --config FILE
        \\  seimbang serve --config FILE
        \\  seimbang reload --socket FILE
        \\  seimbang status --socket FILE
        \\  seimbang shutdown --socket FILE
        \\  seimbang apply --socket FILE --generation N --config FILE
        \\
    , .{});
}

fn hasFlag(args: []const []const u8, name: []const u8) bool {
    for (args[2..]) |arg| {
        if (std.mem.eql(u8, arg, name)) return true;
    }
    return false;
}

fn flagValue(args: []const []const u8, name: []const u8) ![]const u8 {
    var i: usize = 2;
    while (i + 1 < args.len) : (i += 1) {
        if (std.mem.eql(u8, args[i], name)) return args[i + 1];
    }
    std.debug.print("missing {s}\n", .{name});
    return error.MissingFlag;
}

fn control(io: Io, gpa: std.mem.Allocator, socket: []const u8, command: []const u8) !void {
    const stream = try connectControl(io, gpa, socket);
    defer stream.close(io);
    var wbuf: [256]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.writeAll(command);
    try writer.interface.writeAll("\n");
    try writer.interface.flush();
    var buf: [4096]u8 = undefined;
    var reader = stream.reader(io, &buf);
    const line = reader.interface.takeDelimiterExclusive('\n') catch |err| switch (err) {
        error.EndOfStream => reader.interface.buffered(),
        else => return err,
    };
    const Reply = struct { ok: bool };
    const reply = try std.json.parseFromSlice(Reply, gpa, line, .{ .ignore_unknown_fields = true });
    defer reply.deinit();
    var out_buf: [4096]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buf);
    try out.interface.print("{s}\n", .{line});
    try out.interface.flush();
    if (!reply.value.ok) return error.ControlCommandRejected;
}

fn apply(io: Io, gpa: std.mem.Allocator, socket: []const u8, generation: u64, path: []const u8) !void {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(1 << 20));
    defer gpa.free(bytes);
    const stream = try connectControl(io, gpa, socket);
    defer stream.close(io);
    var wbuf: [256]u8 = undefined;
    var writer = stream.writer(io, &wbuf);
    try writer.interface.print("apply {d} {d}\n", .{ generation, bytes.len });
    try writer.interface.writeAll(bytes);
    try writer.interface.flush();
    var buf: [4096]u8 = undefined;
    var reader = stream.reader(io, &buf);
    const line = reader.interface.takeDelimiterExclusive('\n') catch |err| switch (err) {
        error.EndOfStream => reader.interface.buffered(),
        else => return err,
    };
    const Reply = struct { ok: bool };
    const reply = try std.json.parseFromSlice(Reply, gpa, line, .{ .ignore_unknown_fields = true });
    defer reply.deinit();
    var out_buf: [4096]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buf);
    try out.interface.print("{s}\n", .{line});
    try out.interface.flush();
    if (!reply.value.ok) return error.ControlCommandRejected;
}

fn connectControl(io: Io, gpa: std.mem.Allocator, socket: []const u8) !Io.net.Stream {
    if (std.mem.indexOfScalar(u8, socket, ':') != null) {
        var hp = try seimbang.config.parseHostPort(socket);
        if (std.ascii.eqlIgnoreCase(hp.host, "localhost")) hp.host = "127.0.0.1";
        const address = try Io.net.IpAddress.parse(hp.host, hp.port);
        return seimbang.netutil.connect(gpa, io, address, 5000) catch |err| switch (err) {
            error.Timeout => return error.ControlTimeout,
            else => return error.ControlConnectFailed,
        };
    }
    if (@import("builtin").os.tag == .windows) return error.UnsupportedControlSocket;
    const address = try Io.net.UnixAddress.init(socket);
    return address.connect(io);
}
