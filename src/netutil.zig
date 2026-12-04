//! Upstream address resolution and TCP connection deadlines.
const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const net = Io.net;

pub fn disableNagle(stream: net.Stream) void {
    if (builtin.os.tag != .linux) return;
    const enabled: c_int = 1;
    _ = linux.setsockopt(stream.socket.handle, linux.IPPROTO.TCP, linux.TCP.NODELAY, std.mem.asBytes(&enabled), @sizeOf(c_int));
}
const linux = std.os.linux;

pub const ConnectError = error{ Timeout, Canceled, ConnectFailed };

pub fn connectHost(
    allocator: std.mem.Allocator,
    io: Io,
    name: []const u8,
    port: u16,
    timeout_ms: u32,
    evented: bool,
) ConnectError!net.Stream {
    if (net.IpAddress.parse(name, port)) |address| {
        return dial(allocator, io, address, timeout_ms, evented);
    } else |_| {}

    const host = net.HostName.init(name) catch return error.ConnectFailed;
    // ZIO can publish 64 records for each address family and one CNAME.
    var results: [129]net.HostName.LookupResult = undefined;
    var queue: Io.Queue(net.HostName.LookupResult) = .init(&results);
    host.lookup(io, &queue, .{ .port = port }) catch |err| return switch (err) {
        error.Canceled => error.Canceled,
        else => error.ConnectFailed,
    };

    const deadline = connectDeadline(io, timeout_ms);
    while (queue.getOne(io)) |result| {
        const address = switch (result) {
            .address => |ip| ip,
            .canonical_name => continue,
        };
        const remaining = remainingMs(io, deadline) orelse return error.Timeout;
        return dial(allocator, io, address, remaining, evented) catch |err| switch (err) {
            error.ConnectFailed => continue,
            else => return err,
        };
    } else |err| return switch (err) {
        error.Closed => error.ConnectFailed,
        error.Canceled => error.Canceled,
    };
}

fn dial(allocator: std.mem.Allocator, io: Io, address: net.IpAddress, timeout_ms: u32, evented: bool) ConnectError!net.Stream {
    if (!evented) return connect(allocator, io, address, timeout_ms);
    return address.connect(io, .{
        .mode = .stream,
        .timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(timeout_ms), .clock = .awake } },
    }) catch |err| return switch (err) {
        error.Canceled => error.Canceled,
        error.Timeout => error.Timeout,
        else => error.ConnectFailed,
    };
}

pub fn connect(
    allocator: std.mem.Allocator,
    io: Io,
    address: net.IpAddress,
    timeout_ms: u32,
) ConnectError!net.Stream {
    if (builtin.os.tag == .linux) return connectLinux(io, address, timeout_ms);

    // shortcut: non-Linux connect workers may wait for the OS after the caller
    // times out, replace when production support for that platform is needed.
    const task = allocator.create(FallbackConnect) catch return error.ConnectFailed;
    task.* = .{ .allocator = allocator, .io = io, .address = address };
    const thread = std.Thread.spawn(.{}, FallbackConnect.run, .{task}) catch {
        allocator.destroy(task);
        return error.ConnectFailed;
    };
    thread.detach();
    defer task.release();
    try task.done.waitTimeout(io, .{ .duration = .{
        .raw = Io.Duration.fromMilliseconds(timeout_ms),
        .clock = .awake,
    } });
    const stream = task.stream orelse return error.ConnectFailed;
    task.stream = null;
    return stream;
}

fn connectDeadline(io: Io, timeout_ms: u32) i96 {
    return Io.Timestamp.now(io, .awake).nanoseconds + Io.Duration.fromMilliseconds(timeout_ms).nanoseconds;
}

fn remainingMs(io: Io, deadline: i96) ?u32 {
    const nanos = deadline - Io.Timestamp.now(io, .awake).nanoseconds;
    if (nanos <= 0) return null;
    return @intCast(@min(@divTrunc(nanos + std.time.ns_per_ms - 1, std.time.ns_per_ms), std.math.maxInt(u32)));
}

fn connectLinux(io: Io, address: net.IpAddress, timeout_ms: u32) ConnectError!net.Stream {
    const deadline = connectDeadline(io, timeout_ms);
    const family: u32 = switch (address) {
        .ip4 => linux.AF.INET,
        .ip6 => linux.AF.INET6,
    };
    const opened = linux.socket(family, linux.SOCK.STREAM | linux.SOCK.CLOEXEC | linux.SOCK.NONBLOCK, 0);
    if (linux.errno(opened) != .SUCCESS) return error.ConnectFailed;
    const fd: linux.fd_t = @intCast(opened);
    errdefer _ = linux.close(fd);

    var storage: Io.Threaded.PosixAddress = undefined;
    var len = Io.Threaded.addressToPosix(&address, &storage);
    switch (linux.errno(linux.connect(fd, &storage.any, len))) {
        .SUCCESS => {},
        .INPROGRESS, .INTR => {
            var ready = [_]linux.pollfd{.{ .fd = fd, .events = linux.POLL.OUT }};
            while (true) {
                try io.checkCancel();
                const remaining = remainingMs(io, deadline) orelse return error.Timeout;
                const rc = linux.poll(&ready, ready.len, @intCast(@min(remaining, std.math.maxInt(i32))));
                switch (linux.errno(rc)) {
                    .SUCCESS => if (rc != 0) break,
                    .INTR => {},
                    else => return error.ConnectFailed,
                }
            }
            var socket_error: c_int = undefined;
            var error_len: linux.socklen_t = @sizeOf(c_int);
            if (linux.errno(linux.getsockopt(fd, linux.SOL.SOCKET, linux.SO.ERROR, std.mem.asBytes(&socket_error), &error_len)) != .SUCCESS) return error.ConnectFailed;
            if (socket_error == @backingInt(linux.E.TIMEDOUT)) return error.Timeout;
            if (socket_error != 0) return error.ConnectFailed;
        },
        .TIMEDOUT => return error.Timeout,
        else => return error.ConnectFailed,
    }

    // Threaded Io reads and writes expect blocking descriptors.
    const flags = linux.fcntl(fd, linux.F.GETFL, 0);
    if (linux.errno(flags) != .SUCCESS) return error.ConnectFailed;
    if (linux.errno(linux.fcntl(fd, linux.F.SETFL, flags & ~@as(usize, linux.SOCK.NONBLOCK))) != .SUCCESS) return error.ConnectFailed;
    if (linux.errno(linux.getsockname(fd, &storage.any, &len)) != .SUCCESS) return error.ConnectFailed;
    return .{ .socket = .{ .handle = fd, .address = Io.Threaded.addressFromPosix(&storage) } };
}

const FallbackConnect = struct {
    allocator: std.mem.Allocator,
    io: Io,
    address: net.IpAddress,
    done: Io.Semaphore = .{},
    refs: std.atomic.Value(u8) = .init(2),
    stream: ?net.Stream = null,

    fn run(self: *FallbackConnect) void {
        self.stream = self.address.connect(self.io, .{ .mode = .stream }) catch null;
        self.done.post(self.io);
        self.release();
    }

    fn release(self: *FallbackConnect) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        if (self.stream) |stream| stream.close(self.io);
        self.allocator.destroy(self);
    }
};

test "hostname resolves and connects to an IPv4 loopback listener" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = std.testing.io;
    const address = try net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(io, .{ .kernel_backlog = 1 });
    defer listener.deinit(io);
    const client = try connectHost(std.testing.allocator, io, "localhost", listener.socket.address.getPort(), 1000, false);
    defer client.close(io);
    const server = try listener.accept(io);
    defer server.close(io);
    try std.testing.expect(client.socket.address.getPort() != 0);
}
