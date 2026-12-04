//! Certificate preparation and bounded TLS over existing TCP streams.
const std = @import("std");
const builtin = @import("builtin");
const engine = @import("zig_tls");
const config = @import("config.zig");
const Io = std.Io;
const Stream = Io.net.Stream;
const Allocator = std.mem.Allocator;
const Bundle = std.crypto.Certificate.Bundle;
const supported = builtin.os.tag == .linux;
const Pair = if (supported) engine.config.CertKeyPair else void;

pub const UpstreamPolicy = struct {
    roots: Bundle,
    name: []const u8,
    h2: bool = false,
};

const Binding = struct { host: ?[]const u8, key_pair: Pair };

pub const Material = struct {
    arena: std.heap.ArenaAllocator,
    listeners: [][]Binding,
    roots: []?Bundle,

    pub fn prepare(allocator: Allocator, io: Io, cfg: *const config.Config) !Material {
        var arena: std.heap.ArenaAllocator = .init(allocator);
        errdefer arena.deinit();
        const a = arena.allocator();
        const listeners = try a.alloc([]Binding, cfg.listeners.len);
        const roots = try a.alloc(?Bundle, cfg.groups.len);
        const dir = Io.Dir.cwd();
        var certificate_count: usize = 0;
        for (cfg.listeners, listeners) |listener, *bindings| {
            certificate_count += listener.certificates.len;
            if (certificate_count > 64) return error.TooManyCertificates;
            bindings.* = try a.alloc(Binding, listener.certificates.len);
            if (!supported) {
                if (bindings.len != 0) return error.UnsupportedTlsPlatform;
                continue;
            }
            for (listener.certificates, bindings.*) |file, *entry| {
                const cert_pem = try dir.readFileAlloc(io, file.cert_file, allocator, .limited(16 * 1024));
                defer allocator.free(cert_pem);
                const key_pem = try dir.readFileAlloc(io, file.key_file, allocator, .limited(16 * 1024));
                defer {
                    std.crypto.secureZero(u8, key_pem);
                    allocator.free(key_pem);
                }
                const pair = try Pair.fromPem(a, cert_pem, key_pem);
                try validatePair(io, &pair, file.host);
                entry.* = .{ .host = file.host, .key_pair = pair };
            }
        }
        var system: ?Bundle = null;
        for (cfg.groups, roots) |group, *bundle| {
            bundle.* = null;
            if (group.protocol != .https and group.protocol != .h2_tls) continue;
            if (!supported) return error.UnsupportedTlsPlatform;
            const now = Io.Clock.real.now(io);
            if (group.ca_file) |path| {
                var ca: Bundle = .empty;
                const file = try dir.openFile(io, path, .{});
                defer file.close(io);
                if ((try file.stat(io)).size > 1 << 20) return error.TrustBundleTooLarge;
                try ca.addCertsFromFilePath(a, io, now, dir, path);
                if (ca.map.count() == 0) return error.EmptyTrustBundle;
                bundle.* = ca;
            } else {
                if (system == null) {
                    var ca: Bundle = .empty;
                    try ca.rescan(a, io, now);
                    if (ca.map.count() == 0) return error.EmptyTrustBundle;
                    system = ca;
                }
                bundle.* = system;
            }
        }
        return .{ .arena = arena, .listeners = listeners, .roots = roots };
    }

    pub fn deinit(self: *Material) void {
        for (self.listeners) |bindings| {
            for (bindings) |*binding| std.crypto.secureZero(u8, std.mem.asBytes(&binding.key_pair));
        }
        self.arena.deinit();
    }
};

fn validatePair(io: Io, pair: *const Pair, host: ?[]const u8) !void {
    if (pair.bundle.bytes.items.len == 0) return error.EmptyCertificateChain;
    const leaf = try (std.crypto.Certificate{ .buffer = pair.bundle.bytes.items, .index = 0 }).parse();
    const now = Io.Clock.real.now(io).toSeconds();
    if (now < leaf.validity.not_before or now > leaf.validity.not_after) return error.CertificateOutsideValidity;
    if (host) |name| try leaf.verifyHostName(name);
    if (pair.ecdsa_key_pair) |keys| {
        const matches = switch (keys) {
            inline else => |kp| std.mem.eql(u8, leaf.pubKey(), &kp.public_key.toUncompressedSec1()) or
                std.mem.eql(u8, leaf.pubKey(), &kp.public_key.toCompressedSec1()),
        };
        if (!matches) return error.CertificateKeyMismatch;
    } else {
        if (leaf.pub_key_algo != .rsaEncryption) return error.UnsupportedCertificateKey;
        const actual = try engine.rsa.PublicKey.fromDer(leaf.pubKey());
        const expected = pair.key.key.rsa.public;
        if (actual.modulus.v.compare(expected.modulus.v) != .eq or
            actual.public_exponent.v.compare(expected.public_exponent.v) != .eq) return error.CertificateKeyMismatch;
    }
}

const ServerSelection = struct {
    entries: []Binding,
    h2: bool = false,

    fn certificate(ctx: ?*anyopaque, hostname: []const u8) ?*Pair {
        const self: *ServerSelection = @ptrCast(@alignCast(ctx.?));
        for (self.entries[1..]) |*entry| {
            if (std.ascii.eqlIgnoreCase(entry.host.?, hostname)) return &entry.key_pair;
        }
        return null;
    }

    fn alpn(ctx: ?*anyopaque, _: []const u8, offered: []const []const u8) ?[]const u8 {
        const self: *ServerSelection = @ptrCast(@alignCast(ctx.?));
        for ([_][]const u8{ "h2", "http/1.1" }) |protocol| {
            for (offered) |name| if (std.mem.eql(u8, name, protocol)) {
                self.h2 = std.mem.eql(u8, protocol, "h2");
                return protocol;
            };
        }
        return null;
    }
};

pub const Transport = struct {
    allocator: Allocator,
    io: Io,
    socket: Stream,
    raw: SocketReader,
    input: [if (supported) engine.input_buffer_len else 0]u8 = undefined,
    plain: [16 * 1024]u8 = undefined,
    plain_pos: usize = 0,
    plain_end: usize = 0,
    closed: bool = false,
    negotiated_h2: bool = false,
    records: if (supported) engine.nonblock.Connection else void,
    crypto_lock: Io.Mutex = .init,

    pub fn accept(allocator: Allocator, io: Io, socket: Stream, material: *const Material, listener: usize, timeout: Io.Timeout) !*Transport {
        if (!supported) return error.UnsupportedTlsPlatform;
        const transport = try init(allocator, io, socket, timeout);
        errdefer allocator.destroy(transport);
        var output = SocketWriter.init(io, socket, transport.raw.timeout);
        output.writer.buffer = &output.buffer;
        var selection: ServerSelection = .{ .entries = material.listeners[listener] };
        const connected = try engine.server(&transport.raw.reader, &output.writer, .{
            .auth = &selection.entries[0].key_pair,
            .sni_callback = ServerSelection.certificate,
            .sni_callback_ctx = &selection,
            .alpn_callback = ServerSelection.alpn,
            .alpn_callback_ctx = &selection,
            // The provider's preference retry can request a group the peer never offered.
            .send_hello_retry_for_preferred_group = false,
        });
        try output.writer.flush();
        transport.records = .init(connected.cipher);
        transport.negotiated_h2 = selection.h2;
        return transport;
    }

    pub fn connect(allocator: Allocator, io: Io, socket: Stream, policy: UpstreamPolicy, timeout: Io.Timeout) !*Transport {
        if (!supported) return error.UnsupportedTlsPlatform;
        const transport = try init(allocator, io, socket, timeout);
        errdefer allocator.destroy(transport);
        var output = SocketWriter.init(io, socket, transport.raw.timeout);
        output.writer.buffer = &output.buffer;
        const protocol: []const u8 = if (policy.h2) "h2" else "http/1.1";
        var diagnostic: engine.config.Client.Diagnostic = .{};
        const connected = try engine.client(&transport.raw.reader, &output.writer, .{
            .root_ca = policy.roots,
            .host = policy.name,
            .alpn_protocols = &.{protocol},
            .diagnostic = &diagnostic,
        });
        try output.writer.flush();
        if (diagnostic.alpn_protocol) |selected| {
            if (!std.mem.eql(u8, selected, protocol)) return error.AlpnMismatch;
        } else if (policy.h2) return error.AlpnMismatch;
        transport.records = .init(connected.cipher);
        transport.negotiated_h2 = policy.h2;
        return transport;
    }

    fn init(allocator: Allocator, io: Io, socket: Stream, timeout: Io.Timeout) !*Transport {
        const transport = try allocator.create(Transport);
        transport.* = .{
            .allocator = allocator,
            .io = io,
            .socket = socket,
            .raw = undefined,
            .records = undefined,
        };
        transport.raw = .{
            .io = io,
            .socket = socket,
            .timeout = asDeadline(io, timeout),
            .reader = .{ .vtable = &.{ .stream = SocketReader.stream, .readVec = SocketReader.readVec }, .buffer = &transport.input, .seek = 0, .end = 0 },
        };
        return transport;
    }

    pub fn deinit(self: *Transport) void {
        if (!supported) return;
        var alert: [128]u8 = undefined;
        if (self.records.close(&alert)) |encoded| {
            const ms: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromMilliseconds(100), .clock = .awake } };
            writeRaw(self.io, self.socket, encoded, asDeadline(self.io, ms)) catch {};
        } else |_| {}
        std.crypto.secureZero(u8, std.mem.asBytes(&self.records));
        self.allocator.destroy(self);
    }

    pub fn read(self: *Transport, dst: []u8, timeout: Io.Timeout) anyerror!usize {
        if (!supported) return error.UnsupportedTlsPlatform;
        self.raw.timeout = asDeadline(self.io, timeout);
        while (self.plain_pos == self.plain_end) {
            if (self.closed) return 0;
            const head = self.raw.reader.peek(engine.record_header_len) catch |err| return self.raw.failure orelse err;
            const size = engine.record_header_len + @as(usize, std.mem.readInt(u16, head[3..5], .big));
            if (size > self.input.len) return error.TlsRecordTooLarge;
            const record = self.raw.reader.take(size) catch |err| return self.raw.failure orelse err;
            self.crypto_lock.lockUncancelable(self.io);
            const decoded = self.records.decrypt(record, &self.plain);
            self.crypto_lock.unlock(self.io);
            const result = try decoded;
            if (result.ciphertext_pos != size) return error.InvalidTlsRecord;
            self.plain_pos = 0;
            self.plain_end = result.cleartext.len;
            self.closed = result.closed;
        }
        const count = @min(dst.len, self.plain_end - self.plain_pos);
        @memcpy(dst[0..count], self.plain[self.plain_pos..][0..count]);
        self.plain_pos += count;
        return count;
    }

    pub fn writeAll(self: *Transport, bytes: []const u8, timeout: Io.Timeout) anyerror!void {
        if (!supported) return error.UnsupportedTlsPlatform;
        const deadline = asDeadline(self.io, timeout);
        var scratch: [engine.output_buffer_len + 128]u8 = undefined;
        var pending = bytes;
        while (pending.len != 0) {
            self.crypto_lock.lockUncancelable(self.io);
            const encrypted = self.records.encrypt(pending[0..@min(pending.len, 16 * 1024)], &scratch);
            self.crypto_lock.unlock(self.io);
            const result = try encrypted;
            if (result.cleartext_pos == 0) return error.InvalidTlsRecord;
            try writeRaw(self.io, self.socket, result.ciphertext, deadline);
            pending = pending[result.cleartext_pos..];
        }
    }
};

fn asDeadline(io: Io, timeout: Io.Timeout) Io.Timeout {
    if (builtin.os.tag == .windows) return .none;
    return if (timeout.toTimestamp(io)) |stamp| .{ .deadline = stamp } else .none;
}

const SocketReader = struct {
    io: Io,
    socket: Stream,
    timeout: Io.Timeout,
    reader: Io.Reader,
    failure: ?anyerror = null,

    fn stream(reader: *Io.Reader, writer: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        if (reader.buffered().len == 0) try reader.fillMore();
        const consume = limit.minInt(reader.buffered().len);
        try writer.writeAll(reader.buffered()[0..consume]);
        reader.toss(consume);
        return consume;
    }

    fn readVec(reader: *Io.Reader, data: [][]u8) Io.Reader.Error!usize {
        const self: *SocketReader = @alignCast(@fieldParentPtr("reader", reader));
        var buffers: [2][]u8 = undefined;
        const count, const direct = try reader.writableVector(&buffers, data[0..1]);
        self.failure = null;
        const operation = self.io.operateTimeout(.{ .net_read = .{
            .socket_handle = self.socket.socket.handle,
            .data = buffers[0..count],
        } }, self.timeout) catch |err| {
            self.failure = err;
            return error.ReadFailed;
        };
        const received = operation.net_read catch return error.ReadFailed;
        if (received.data_len == 0) return error.EndOfStream;
        const consumed = @min(received.data_len, direct);
        reader.end += received.data_len - consumed;
        return consumed;
    }
};

const SocketWriter = struct {
    io: Io,
    socket: Stream,
    timeout: Io.Timeout,
    writer: Io.Writer,
    buffer: [engine.output_buffer_len]u8 = undefined,

    fn init(io: Io, socket: Stream, timeout: Io.Timeout) SocketWriter {
        return .{
            .io = io,
            .socket = socket,
            .timeout = timeout,
            .writer = .{ .vtable = &.{ .drain = drain }, .buffer = undefined },
        };
    }

    fn drain(writer: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
        const self: *SocketWriter = @alignCast(@fieldParentPtr("writer", writer));
        writeRaw(self.io, self.socket, writer.buffered(), self.timeout) catch return error.WriteFailed;
        writer.end = 0;
        var sent: usize = 0;
        for (data[0 .. data.len - 1]) |part| {
            writeRaw(self.io, self.socket, part, self.timeout) catch return error.WriteFailed;
            sent += part.len;
        }
        const tail = data[data.len - 1];
        for (0..splat) |_| writeRaw(self.io, self.socket, tail, self.timeout) catch return error.WriteFailed;
        return sent + tail.len * splat;
    }
};

fn writeRaw(io: Io, socket: Stream, bytes: []const u8, timeout: Io.Timeout) !void {
    var pending = bytes;
    while (pending.len != 0) {
        const result = try io.operateTimeout(.{ .net_write = .{
            .socket_handle = socket.socket.handle,
            .data = &.{pending},
        } }, timeout);
        const written = try result.net_write;
        if (written == 0) return error.WriteFailed;
        pending = pending[written..];
    }
}
