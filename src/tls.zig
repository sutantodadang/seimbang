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

const rsa_pkcs1_begin = "-----BEGIN RSA PRIVATE KEY-----";
const rsa_pkcs1_end = "-----END RSA PRIVATE KEY-----";
const pkcs8_begin = "-----BEGIN PRIVATE KEY-----";
const pkcs8_end = "-----END PRIVATE KEY-----";
const rsa_algorithm_identifier = [_]u8{ 0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00 };

fn derLengthSize(length: usize) usize {
    if (length < 128) return 1;
    var bytes: usize = 0;
    var remaining = length;
    while (remaining != 0) : (remaining >>= 8) bytes += 1;
    return bytes + 1;
}

fn appendDerLength(output: *std.ArrayList(u8), allocator: Allocator, length: usize) !void {
    if (length < 128) return output.append(allocator, @intCast(length));
    var bytes: [@sizeOf(usize)]u8 = undefined;
    var count: usize = 0;
    var remaining = length;
    while (remaining != 0) : (remaining >>= 8) {
        bytes[count] = @truncate(remaining);
        count += 1;
    }
    try output.append(allocator, 0x80 | @as(u8, @intCast(count)));
    while (count != 0) {
        count -= 1;
        try output.append(allocator, bytes[count]);
    }
}

fn normalizePrivateKeyPem(allocator: Allocator, pem: []const u8) ![]u8 {
    const trimmed = std.mem.trimStart(u8, pem, " \r\n\t");
    if (!std.mem.startsWith(u8, trimmed, rsa_pkcs1_begin)) return try allocator.dupe(u8, pem);
    if (pem.len > 16 * 1024) return error.PrivateKeyTooLarge;
    const begin = std.mem.indexOf(u8, trimmed, rsa_pkcs1_begin).? + rsa_pkcs1_begin.len;
    const end = std.mem.indexOfPos(u8, trimmed, begin, rsa_pkcs1_end) orelse return error.InvalidRsaPrivateKeyPem;
    const encoded = std.mem.trim(u8, trimmed[begin..end], " \r\n\t");
    const decoder = std.base64.standard.decoderWithIgnore(" \r\n\t");
    const raw = try allocator.alloc(u8, decoder.calcSizeUpperBound(encoded.len));
    defer {
        std.crypto.secureZero(u8, raw);
        allocator.free(raw);
    }
    const raw_len = decoder.decode(raw, encoded) catch return error.InvalidRsaPrivateKeyPem;
    const pkcs1 = raw[0..raw_len];

    var der: std.ArrayList(u8) = .empty;
    defer {
        std.crypto.secureZero(u8, der.items);
        der.deinit(allocator);
    }
    const version = [_]u8{ 0x02, 0x01, 0x00 };
    const octet_header_len = 1 + derLengthSize(pkcs1.len);
    const contents_len = version.len + rsa_algorithm_identifier.len + octet_header_len + pkcs1.len;
    try der.append(allocator, 0x30);
    try appendDerLength(&der, allocator, contents_len);
    try der.appendSlice(allocator, &version);
    try der.appendSlice(allocator, &rsa_algorithm_identifier);
    try der.append(allocator, 0x04);
    try appendDerLength(&der, allocator, pkcs1.len);
    try der.appendSlice(allocator, pkcs1);

    const encoded_pkcs8 = try allocator.alloc(u8, std.base64.standard.Encoder.calcSize(der.items.len));
    defer allocator.free(encoded_pkcs8);
    _ = std.base64.standard.Encoder.encode(encoded_pkcs8, der.items);
    var output: std.ArrayList(u8) = .empty;
    errdefer {
        std.crypto.secureZero(u8, output.items);
        output.deinit(allocator);
    }
    try output.appendSlice(allocator, pkcs8_begin);
    try output.append(allocator, '\n');
    for (encoded_pkcs8, 0..) |byte, index| {
        try output.append(allocator, byte);
        if ((index + 1) % 64 == 0) try output.append(allocator, '\n');
    }
    if (encoded_pkcs8.len % 64 != 0) try output.append(allocator, '\n');
    try output.appendSlice(allocator, pkcs8_end);
    try output.append(allocator, '\n');
    return try output.toOwnedSlice(allocator);
}

test "traditional RSA private key PEM is wrapped as PKCS8" {
    const pem = "-----BEGIN RSA PRIVATE KEY-----\nMAA=\n-----END RSA PRIVATE KEY-----\n";
    const normalized = try normalizePrivateKeyPem(std.testing.allocator, pem);
    defer {
        std.crypto.secureZero(u8, normalized);
        std.testing.allocator.free(normalized);
    }
    try std.testing.expect(std.mem.startsWith(u8, normalized, pkcs8_begin));
    try std.testing.expect(std.mem.endsWith(u8, normalized, pkcs8_end ++ "\n"));
}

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

    pub fn prepare(allocator: Allocator, io: Io, cfg: *config.Config) !Material {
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
                const cert_pem = if (file.cert_pem) |pem|
                    try allocator.dupe(u8, pem)
                else
                    try dir.readFileAlloc(io, file.cert_file.?, allocator, .limited(16 * 1024));
                defer allocator.free(cert_pem);
                const raw_key_pem = if (file.key_pem) |pem|
                    try allocator.dupe(u8, pem)
                else
                    try dir.readFileAlloc(io, file.key_file.?, allocator, .limited(16 * 1024));
                if (file.key_pem) |pem| std.crypto.secureZero(u8, pem);
                defer {
                    std.crypto.secureZero(u8, raw_key_pem);
                    allocator.free(raw_key_pem);
                }
                const key_pem = try normalizePrivateKeyPem(allocator, raw_key_pem);
                defer {
                    std.crypto.secureZero(u8, key_pem);
                    allocator.free(key_pem);
                }
                const pair = try Pair.fromPem(a, cert_pem, key_pem);
                validatePair(io, &pair, if (file.verify_hostname) file.host else null) catch |err| {
                    if (err == error.CertificateHostMismatch) {
                        std.log.warn("TLS certificate does not match configured host {s}", .{file.host orelse "<default>"});
                    }
                    return err;
                };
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

/// Check an individual Secret before it can invalidate a shared Gateway snapshot.
pub fn validatePemPair(allocator: Allocator, io: Io, cert: []const u8, key: []const u8) !void {
    if (!supported) return error.UnsupportedTlsPlatform;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const normalized = try normalizePrivateKeyPem(allocator, key);
    defer {
        std.crypto.secureZero(u8, normalized);
        allocator.free(normalized);
    }
    var pair = try Pair.fromPem(arena.allocator(), cert, normalized);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pair));
    try validatePair(io, &pair, null);
}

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
        for (self.entries) |*entry| {
            if (entry.host) |host| if (certificateHostMatches(host, hostname)) return &entry.key_pair;
        }
        return if (self.entries.len != 0 and self.entries[0].host == null) &self.entries[0].key_pair else null;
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

fn certificateHostMatches(pattern: []const u8, hostname: []const u8) bool {
    if (std.ascii.eqlIgnoreCase(pattern, hostname)) return true;
    if (!std.mem.startsWith(u8, pattern, "*.")) return false;
    const suffix = pattern[1..];
    if (hostname.len <= suffix.len or !std.ascii.eqlIgnoreCase(hostname[hostname.len - suffix.len ..], suffix)) return false;
    return std.mem.indexOfScalar(u8, hostname[0 .. hostname.len - suffix.len], '.') == null;
}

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
