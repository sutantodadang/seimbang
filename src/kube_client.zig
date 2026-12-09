//! Bounded Kubernetes HTTP/1.1 requests over verified zig-tls connections.
const std = @import("std");
const Io = std.Io;
const tls = @import("zig_tls");

const max_response_bytes = 8 << 20;
const max_header_bytes = 64 << 10;
const max_line_bytes = 1 << 20;

pub const Client = struct {
    /// Owns response slices returned by `get` and `patch`.
    allocator: std.mem.Allocator,
    io: Io,
    host: []const u8,
    port: u16,
    authorization: []u8,
    token_file: ?[]u8 = null,
    ca_bundle: *std.crypto.Certificate.Bundle,

    pub fn init(
        allocator: std.mem.Allocator,
        io: Io,
        api_server: []const u8,
        token: []const u8,
        ca_file: []const u8,
    ) !Client {
        if (!std.mem.startsWith(u8, api_server, "https://")) return error.KubernetesApiMustUseHttps;
        if (token.len == 0 or token.len > 16 * 1024) return error.InvalidServiceAccountToken;
        if (std.mem.indexOfAny(u8, token, "\r\n") != null) return error.InvalidServiceAccountToken;

        const authority = api_server[8..];
        if (authority.len == 0 or std.mem.indexOfAny(u8, authority, "/?#@\r\n") != null)
            return error.InvalidKubernetesApiAddress;
        const host, const port = try splitAuthority(authority);
        const ca_bundle = try allocator.create(std.crypto.Certificate.Bundle);
        ca_bundle.* = .empty;
        errdefer {
            ca_bundle.deinit(allocator);
            allocator.destroy(ca_bundle);
        }
        const now = Io.Clock.real.now(io);
        try ca_bundle.addCertsFromFilePath(allocator, io, now, Io.Dir.cwd(), ca_file);
        if (ca_bundle.map.count() == 0) return error.EmptyKubernetesCaBundle;

        const authorization = try std.fmt.allocPrint(allocator, "Bearer {s}", .{token});
        errdefer allocator.free(authorization);
        const host_owned = try allocator.dupe(u8, host);
        errdefer allocator.free(host_owned);
        return .{
            .allocator = allocator,
            .io = io,
            .host = host_owned,
            .port = port,
            .authorization = authorization,
            .ca_bundle = ca_bundle,
        };
    }

    pub fn deinit(self: *Client) void {
        self.allocator.free(self.host);
        if (self.token_file) |path| self.allocator.free(path);
        std.crypto.secureZero(u8, self.authorization);
        self.allocator.free(self.authorization);
        self.ca_bundle.deinit(self.allocator);
        self.allocator.destroy(self.ca_bundle);
        self.* = undefined;
    }

    /// Read projected service-account tokens again for each API request;
    /// Kubernetes rotates these files while the controller stays running.
    pub fn setTokenFile(self: *Client, path: []const u8) !void {
        if (path.len == 0 or path.len > 4096 or std.mem.indexOfAny(u8, path, "\r\n") != null)
            return error.InvalidServiceAccountTokenPath;
        const owned = try self.allocator.dupe(u8, path);
        if (self.token_file) |old| self.allocator.free(old);
        self.token_file = owned;
    }

    fn refreshAuthorization(self: *Client) !void {
        const path = self.token_file orelse return;
        const raw = try Io.Dir.cwd().readFileAlloc(self.io, path, self.allocator, .limited(16 * 1024));
        defer {
            std.crypto.secureZero(u8, raw);
            self.allocator.free(raw);
        }
        const token = std.mem.trim(u8, raw, " \r\n\t");
        if (token.len == 0 or std.mem.indexOfAny(u8, token, "\r\n") != null) return error.InvalidServiceAccountToken;
        const authorization = try std.fmt.allocPrint(self.allocator, "Bearer {s}", .{token});
        std.crypto.secureZero(u8, self.authorization);
        self.allocator.free(self.authorization);
        self.authorization = authorization;
    }

    /// Returned bytes belong to `self.allocator` and must be freed by it.
    pub fn get(self: *Client, path: []const u8) ![]u8 {
        return self.request(path, null);
    }

    /// Returned bytes belong to `self.allocator` and must be freed by it.
    pub fn patch(self: *Client, path: []const u8, body: []const u8) ![]u8 {
        return self.request(path, body);
    }

    pub fn watch(
        self: *Client,
        path: []const u8,
        context: *anyopaque,
        callback: *const fn (*anyopaque, std.json.Value) anyerror!void,
    ) !void {
        try self.refreshAuthorization();
        try validateApiPath(path);
        var connection = try Transport.init(self, path, null);
        defer connection.deinit();
        var reader = ApiReader{ .connection = connection };
        const headers = try readResponseHeaders(self.allocator, &reader);
        if (headers.status == 410) return error.KubernetesResourceVersionExpired;
        if (headers.status != 200) return error.KubernetesWatchRejected;

        var line = std.ArrayList(u8).empty;
        defer line.deinit(self.allocator);
        if (headers.chunked) {
            while (true) {
                const chunk_line = try reader.readLine(128);
                defer self.allocator.free(chunk_line);
                const size_text = std.mem.sliceTo(chunk_line, ';');
                const size = try std.fmt.parseInt(usize, size_text, 16);
                if (size == 0) {
                    while (true) {
                        const trailer = try reader.readLine(max_header_bytes);
                        defer self.allocator.free(trailer);
                        if (trailer.len == 0) break;
                    }
                    return;
                }
                var remaining = size;
                var chunk: [4096]u8 = undefined;
                while (remaining != 0) {
                    const count = @min(remaining, chunk.len);
                    _ = try reader.readExact(&chunk, count);
                    remaining -= count;
                    try deliverWatchBytes(self.allocator, &line, chunk[0..count], context, callback);
                }
                if (!std.mem.eql(u8, try reader.readExact(&chunk, 2), "\r\n")) return error.InvalidKubernetesChunk;
            }
        }

        if (headers.content_length) |length| {
            var remaining = length;
            var chunk: [4096]u8 = undefined;
            while (remaining != 0) {
                const count = @min(remaining, chunk.len);
                _ = try reader.readExact(&chunk, count);
                remaining -= count;
                try deliverWatchBytes(self.allocator, &line, chunk[0..count], context, callback);
            }
            return;
        }
        var chunk: [4096]u8 = undefined;
        while (true) {
            const count = try reader.readSome(&chunk);
            if (count == 0) return;
            try deliverWatchBytes(self.allocator, &line, chunk[0..count], context, callback);
        }
    }

    fn request(self: *Client, path: []const u8, body: ?[]const u8) ![]u8 {
        try self.refreshAuthorization();
        try validateApiPath(path);
        var connection = try Transport.init(self, path, body);
        defer connection.deinit();
        var reader = ApiReader{ .connection = connection };
        const headers = try readResponseHeaders(self.allocator, &reader);
        if (headers.status < 200 or headers.status >= 300) {
            return switch (headers.status) {
                400 => error.KubernetesApiBadRequest,
                401 => error.KubernetesApiUnauthorized,
                403 => error.KubernetesApiForbidden,
                404 => error.KubernetesResourceNotFound,
                409 => error.KubernetesConflict,
                422 => error.KubernetesApiInvalidResource,
                else => error.KubernetesApiRejectedRequest,
            };
        }
        return try readResponseBody(self.allocator, &reader, headers);
    }
};

const Transport = struct {
    allocator: std.mem.Allocator,
    io: Io,
    stream: Io.net.Stream,
    network_read_buffer: [tls.input_buffer_len]u8,
    network_write_buffer: [tls.output_buffer_len]u8,
    network_reader: Io.net.Stream.Reader,
    network_writer: Io.net.Stream.Writer,
    tls_connection: tls.Connection,

    fn init(client: *Client, path: []const u8, body: ?[]const u8) !*Transport {
        const self = try client.allocator.create(Transport);
        errdefer client.allocator.destroy(self);
        self.allocator = client.allocator;
        self.io = client.io;
        self.stream = try resolveAndConnect(client);
        errdefer self.stream.close(client.io);
        self.network_reader = self.stream.reader(client.io, &self.network_read_buffer);
        self.network_writer = self.stream.writer(client.io, &self.network_write_buffer);
        self.tls_connection = try tls.client(
            &self.network_reader.interface,
            &self.network_writer.interface,
            .{ .host = client.host, .root_ca = client.ca_bundle.* },
        );
        const method = if (body != null) "PATCH" else "GET";
        const request_body = body orelse "";
        const request_text = try std.fmt.allocPrint(
            client.allocator,
            "{s} {s} HTTP/1.1\r\nHost: {s}\r\nAuthorization: {s}\r\nAccept-Encoding: identity\r\nConnection: close\r\nContent-Length: {d}\r\n{s}\r\n{s}",
            .{ method, path, client.host, client.authorization, request_body.len, if (body != null) "Content-Type: application/merge-patch+json\r\n" else "", request_body },
        );
        defer client.allocator.free(request_text);
        try self.tls_connection.writeAll(request_text);
        return self;
    }

    fn deinit(self: *Transport) void {
        self.stream.close(self.io);
        self.allocator.destroy(self);
    }
};

fn resolveAndConnect(client: *Client) !Io.net.Stream {
    const host = try std.fmt.allocPrintSentinel(client.allocator, "{s}", .{client.host}, 0);
    defer client.allocator.free(host);
    const service = try std.fmt.allocPrintSentinel(client.allocator, "{d}", .{client.port}, 0);
    defer client.allocator.free(service);
    const hints = std.c.addrinfo{
        .flags = .{},
        .family = std.c.AF.UNSPEC,
        .socktype = std.c.SOCK.STREAM,
        .protocol = std.c.IPPROTO.TCP,
        .addrlen = 0,
        .addr = null,
        .canonname = null,
        .next = null,
    };
    var result: ?*std.c.addrinfo = null;
    if (@backingInt(std.c.getaddrinfo(host.ptr, service.ptr, &hints, &result)) != 0) return error.KubernetesNameResolutionFailed;
    defer if (result) |head| std.c.freeaddrinfo(head);

    var last_error: anyerror = error.KubernetesConnectFailed;
    var item = result;
    while (item) |entry| : (item = entry.next) {
        const address: ?Io.net.IpAddress = if (entry.family == std.c.AF.INET) blk: {
            const socket_address: *const std.c.sockaddr.in = @ptrCast(@alignCast(entry.addr orelse continue));
            const address_bytes: *const [4]u8 = @ptrCast(&socket_address.addr);
            break :blk .{ .ip4 = .{
                .bytes = address_bytes.*,
                .port = std.mem.bigToNative(u16, socket_address.port),
            } };
        } else if (entry.family == std.c.AF.INET6) blk: {
            const socket_address: *const std.c.sockaddr.in6 = @ptrCast(@alignCast(entry.addr orelse continue));
            break :blk .{ .ip6 = .{
                .bytes = socket_address.addr,
                .port = std.mem.bigToNative(u16, socket_address.port),
                .interface = .none,
            } };
        } else null;
        const resolved = address orelse continue;
        return resolved.connect(client.io, .{ .mode = .stream }) catch |err| {
            last_error = err;
            continue;
        };
    }
    return last_error;
}

const ApiReader = struct {
    connection: *Transport,
    buffer: [4096]u8 = undefined,
    offset: usize = 0,
    end: usize = 0,

    fn readSome(self: *ApiReader, output: []u8) !usize {
        if (self.offset == self.end) {
            self.end = try self.connection.tls_connection.read(&self.buffer);
            self.offset = 0;
            if (self.end == 0) return 0;
        }
        const count = @min(output.len, self.end - self.offset);
        @memcpy(output[0..count], self.buffer[self.offset..][0..count]);
        self.offset += count;
        return count;
    }

    fn readExact(self: *ApiReader, output: []u8, length: usize) ![]u8 {
        if (length > output.len) return error.InvalidKubernetesReadLength;
        var offset: usize = 0;
        while (offset < length) {
            const count = try self.readSome(output[offset..length]);
            if (count == 0) return error.UnexpectedEndOfKubernetesResponse;
            offset += count;
        }
        return output[0..length];
    }

    fn readLine(self: *ApiReader, max_bytes: usize) ![]u8 {
        var line = std.ArrayList(u8).empty;
        errdefer line.deinit(self.connection.allocator);
        defer line.deinit(self.connection.allocator);
        var byte: [1]u8 = undefined;
        while (true) {
            if (line.items.len >= max_bytes) return error.KubernetesLineTooLarge;
            if (try self.readSome(&byte) == 0) return error.UnexpectedEndOfKubernetesResponse;
            if (byte[0] == '\n') break;
            try line.append(self.connection.allocator, byte[0]);
        }
        return self.connection.allocator.dupe(u8, std.mem.trimEnd(u8, line.items, "\r"));
    }
};

const ResponseHeaders = struct {
    status: u16,
    content_length: ?usize = null,
    chunked: bool = false,
};

fn readResponseHeaders(allocator: std.mem.Allocator, reader: *ApiReader) !ResponseHeaders {
    const status_line = try reader.readLine(8192);
    defer allocator.free(status_line);
    var status_parts = std.mem.tokenizeScalar(u8, status_line, ' ');
    const version = status_parts.next() orelse return error.InvalidKubernetesStatusLine;
    if (!std.mem.startsWith(u8, version, "HTTP/1.")) return error.InvalidKubernetesStatusLine;
    const status = try std.fmt.parseInt(u16, status_parts.next() orelse return error.InvalidKubernetesStatusLine, 10);
    var result = ResponseHeaders{ .status = status };
    var header_bytes: usize = status_line.len + 2;
    while (true) {
        const line = try reader.readLine(max_header_bytes);
        defer allocator.free(line);
        header_bytes += line.len + 2;
        if (header_bytes > max_header_bytes) return error.KubernetesHeadersTooLarge;
        if (line.len == 0) return result;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.InvalidKubernetesHeader;
        const name = std.mem.trim(u8, line[0..colon], " \t");
        const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
        if (std.ascii.eqlIgnoreCase(name, "content-length")) {
            if (result.content_length != null) return error.InvalidKubernetesContentLength;
            result.content_length = try std.fmt.parseInt(usize, value, 10);
            if (result.content_length.? > max_response_bytes) return error.KubernetesResponseTooLarge;
        } else if (std.ascii.eqlIgnoreCase(name, "transfer-encoding") and std.ascii.eqlIgnoreCase(value, "chunked")) {
            result.chunked = true;
        }
    }
}

fn readResponseBody(allocator: std.mem.Allocator, reader: *ApiReader, headers: ResponseHeaders) ![]u8 {
    var body = std.ArrayList(u8).empty;
    errdefer body.deinit(allocator);
    if (headers.chunked) {
        while (true) {
            const chunk_line = try reader.readLine(128);
            defer allocator.free(chunk_line);
            const size = try std.fmt.parseInt(usize, std.mem.sliceTo(chunk_line, ';'), 16);
            if (size == 0) {
                while (true) {
                    const trailer = try reader.readLine(max_header_bytes);
                    defer allocator.free(trailer);
                    if (trailer.len == 0) break;
                }
                return body.toOwnedSlice(allocator);
            }
            if (size > max_response_bytes - body.items.len) return error.KubernetesResponseTooLarge;
            const start = body.items.len;
            try body.resize(allocator, start + size);
            _ = try reader.readExact(body.items[start..], size);
            var crlf: [2]u8 = undefined;
            if (!std.mem.eql(u8, try reader.readExact(&crlf, 2), "\r\n")) return error.InvalidKubernetesChunk;
        }
    }
    if (headers.content_length) |length| {
        try body.resize(allocator, length);
        _ = try reader.readExact(body.items, length);
        return body.toOwnedSlice(allocator);
    }
    var chunk: [4096]u8 = undefined;
    while (true) {
        const count = try reader.readSome(&chunk);
        if (count == 0) return body.toOwnedSlice(allocator);
        if (count > max_response_bytes - body.items.len) return error.KubernetesResponseTooLarge;
        try body.appendSlice(allocator, chunk[0..count]);
    }
}

fn deliverWatchBytes(
    allocator: std.mem.Allocator,
    line: *std.ArrayList(u8),
    bytes: []const u8,
    context: *anyopaque,
    callback: *const fn (*anyopaque, std.json.Value) anyerror!void,
) !void {
    for (bytes) |byte| {
        if (byte == '\n') {
            const text = std.mem.trimEnd(u8, line.items, "\r");
            if (text.len != 0) {
                const event = try std.json.parseFromSlice(std.json.Value, allocator, text, .{});
                defer event.deinit();
                try callback(context, event.value);
            }
            line.clearRetainingCapacity();
        } else {
            if (line.items.len >= max_line_bytes) return error.KubernetesWatchEventTooLarge;
            try line.append(allocator, byte);
        }
    }
}

fn splitAuthority(authority: []const u8) !struct { []const u8, u16 } {
    if (authority[0] == '[') {
        const close = std.mem.indexOfScalar(u8, authority, ']') orelse return error.InvalidKubernetesApiAddress;
        const host = authority[1..close];
        if (host.len == 0) return error.InvalidKubernetesApiAddress;
        if (close + 1 == authority.len) return .{ host, 443 };
        if (authority[close + 1] != ':') return error.InvalidKubernetesApiAddress;
        return .{ host, try std.fmt.parseInt(u16, authority[close + 2 ..], 10) };
    }
    if (std.mem.lastIndexOfScalar(u8, authority, ':')) |colon| {
        if (std.mem.indexOfScalar(u8, authority, ':') != colon) return error.InvalidKubernetesApiAddress;
        if (colon == 0) return error.InvalidKubernetesApiAddress;
        return .{ authority[0..colon], try std.fmt.parseInt(u16, authority[colon + 1 ..], 10) };
    }
    return .{ authority, 443 };
}

pub fn validateApiPath(path: []const u8) error{InvalidKubernetesApiPath}!void {
    if (path.len == 0 or path[0] != '/' or std.mem.indexOfAny(u8, path, "\r\n") != null) {
        return error.InvalidKubernetesApiPath;
    }
}
