const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const filter = b.option([]const u8, "test-filter", "Only run tests whose name contains this text");
    const filters: []const []const u8 = if (filter) |f| &.{f} else &.{};

    const mod = b.addModule("seimbang", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
    });
    if (target.result.os.tag == .linux) {
        if (b.lazyDependency("zig_tls", .{ .target = target, .optimize = optimize })) |tls| {
            mod.addImport("zig_tls", tlsWithAlpn(b, tls));
        }
        const backend = b.option(enum { epoll, io_uring }, "linux-reactor", "Linux kernel I/O backend") orelse .epoll;
        if (b.lazyDependency("zio", .{ .target = target, .optimize = optimize, .backend = backend })) |zio| {
            mod.addImport("zio", zio.module("zio"));
        }
        if (b.lazyDependency("httpx", .{ .target = target, .optimize = optimize })) |httpx| {
            mod.addImport("httpx", http2WithManualCredit(b, httpx));
        }
    }

    const exe = b.addExecutable(.{
        .name = "seimbang",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "seimbang", .module = mod },
            },
        }),
    });
    b.installArtifact(exe);

    if (target.result.os.tag == .linux) {
        const controller_exe = b.addExecutable(.{
            .name = "seimbang-controller",
            .root_module = b.createModule(.{
                .root_source_file = b.path("src/controller_main.zig"),
                .target = target,
                .optimize = optimize,
                .imports = &.{.{ .name = "seimbang", .module = mod }},
            }),
        });
        b.installArtifact(controller_exe);
    }

    const run_step = b.step("run", "Run the app");
    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    run_cmd.addPassthruArgs();
    run_step.dependOn(&run_cmd.step);

    const test_step = b.step("test", "Run unit tests");

    const mod_tests = b.addTest(.{ .root_module = mod, .filters = filters });
    test_step.dependOn(&b.addRunArtifact(mod_tests).step);

    const exe_tests = b.addTest(.{ .root_module = exe.root_module, .filters = filters });
    test_step.dependOn(&b.addRunArtifact(exe_tests).step);

    _ = addModuleTest(b, test_step, target, mod, "tests/route_test.zig", filters);
    _ = addModuleTest(b, test_step, target, mod, "tests/config_store_test.zig", filters);
    if (target.result.os.tag == .linux) {
        _ = addModuleTest(b, test_step, target, mod, "tests/kube_client_test.zig", filters);
    }
    _ = addModuleTest(b, test_step, target, mod, "tests/kube_translate_test.zig", filters);

    // test-proxy starts the built binary from zig-out/bin on loopback.
    const proxy_mod = addModuleTest(b, null, target, mod, "tests/proxy_test.zig", filters);
    const proxy_step = b.step("test-proxy", "Run black-box proxy tests against the built binary");
    const proxy_run = b.addRunArtifact(proxy_mod);
    proxy_run.setCwd(b.path("."));
    proxy_run.step.dependOn(b.getInstallStep());
    proxy_step.dependOn(&proxy_run.step);
}

fn tlsWithAlpn(b: *std.Build, dependency: *std.Build.Dependency) *std.Build.Module {
    const provider = dependency.module("tls");
    const source = "src/handshake_server.zig";
    b.dependOnFileContents(dependency.path(source));
    const dir = dependency.builder.root.openDir(b.graph.io, "src", .{}) catch @panic("cannot open pinned TLS sources");
    defer dir.close(b.graph.io);
    const original = dir.readFileAlloc(b.graph.io, "handshake_server.zig", b.allocator, .limited(1 << 20)) catch @panic("cannot read pinned TLS handshake source");
    const tls12 = replaceOnce(
        b,
        original,
        "try w.int(u16, 5); // Extensions total length",
        "try w.int(u16, 5 + (if (h.selected_alpn) |p| @as(usize, 7) + p.len else 0));",
    );
    const tls12_extension = replaceOnce(
        b,
        tls12,
        "try w.int(u8, 0); // renegotiated_connection length (0 for initial handshake)",
        "try w.int(u8, 0); // renegotiated_connection length (0 for initial handshake)\n" ++
            "        if (h.selected_alpn) |p| try alpn.writeExtension(w, &.{p});",
    );
    const tls13 = replaceOnce(b, tls12_extension, "ext_bytes += 4 + 1 + p.len", "ext_bytes += 7 + p.len");
    const tls13_extension = replaceOnce(b, tls13,
        \\                try ee_w.enumValue(proto.Extension.application_layer_protocol_negotiation);
        \\                try ee_w.int(u16, 1 + p.len);
        \\                try ee_w.byte(@intCast(p.len));
        \\                try ee_w.slice(p);
    , "                try alpn.writeExtension(&ee_w, &.{p});");
    const negotiated = replaceOnce(b, tls13_extension,
        \\            opt.alpn_protocols,
        \\        );
    ,
        \\            opt.alpn_protocols,
        \\        );
        \\        if (h.client_alpn_protocols.len != 0 and (opt.alpn_protocols.len != 0 or opt.alpn_callback != null) and h.selected_alpn == null) {
        \\            try h.writeAlert(null, error.TlsNoApplicationProtocol);
        \\            return error.TlsNoApplicationProtocol;
        \\        }
    );
    const sources = b.addWriteFiles();
    const patched = sources.addCopyDirectory(dependency.path("src"), "src", .{ .exclude_extensions = &.{ "handshake_server.zig", "handshake_client.zig" } });
    // TLS 1.2 does not start the server write cipher until ChangeCipherSpec
    // at the end of clientFlight2Tls12. A chosen suite alone is insufficient.
    const tls12_alert = replaceOnce(
        b,
        negotiated,
        "try h.writeAlert(if (h.cipher_suite.validate()) |_| &h.cipher else |_| null, err);",
        "if (err != error.WriteFailed) try h.writeAlert(null, err);",
    );
    _ = sources.add("src/handshake_server.zig", tls12_alert);
    const client_source = "src/handshake_client.zig";
    b.dependOnFileContents(dependency.path(client_source));
    const client = dir.readFileAlloc(b.graph.io, "handshake_client.zig", b.allocator, .limited(1 << 20)) catch @panic("cannot read pinned TLS client source");
    const storage = replaceOnce(b, client, "    selected_alpn: ?alpn.Protocol = null,",
        \\    selected_alpn: ?alpn.Protocol = null,
        \\    selected_alpn_buf: [255]u8 = undefined,
    );
    const parser = replaceOnce(b, storage, "    /// Parse server hello message.",
        \\    /// Parse the single selected protocol from an ALPN ProtocolNameList.
        \\    fn takeAlpn(h: *Self, bytes: []const u8) !void {
        \\        if (h.selected_alpn != null or bytes.len < 4) return error.TlsDecodeError;
        \\        const length: usize = bytes[2];
        \\        if (length == 0 or bytes.len != length + 3 or mem.readInt(u16, bytes[0..2], .big) != length + 1)
        \\            return error.TlsDecodeError;
        \\        h.selected_alpn = try common.dupe(&h.selected_alpn_buf, bytes[3..]);
        \\    }
        \\
        \\    /// Parse server hello message.
    );
    const client12 = replaceOnce(b, parser, "                    .pre_shared_key => {\n                        h.pre_shared_selected_identity = try d.decode(u16);",
        \\                    .application_layer_protocol_negotiation => try h.takeAlpn(try d.slice(len)),
        \\                    .pre_shared_key => {
        \\                        h.pre_shared_selected_identity = try d.decode(u16);
    );
    const client13 = replaceOnce(b, client12,
        \\            if (ext_type == .application_layer_protocol_negotiation and ext_len > 1) {
        \\                const plen = body[idx];
        \\                if (plen + 1 == ext_len) {
        \\                    h.selected_alpn = body[idx + 1 .. idx + 1 + plen];
        \\                }
        \\            }
    , "            if (ext_type == .application_layer_protocol_negotiation) try h.takeAlpn(body[idx..][0..ext_len]);");
    const diagnostic_storage = replaceOnce(b, client13, "        alpn_protocol: ?alpn.Protocol = null,",
        \\        alpn_protocol: ?alpn.Protocol = null,
        \\        alpn_protocol_buf: [255]u8 = undefined,
    );
    const diagnostic = replaceOnce(
        b,
        diagnostic_storage,
        "            d.alpn_protocol = h.selected_alpn;",
        "            d.alpn_protocol = if (h.selected_alpn) |p| common.dupe(&d.alpn_protocol_buf, p) catch unreachable else null;",
    );
    _ = sources.add(client_source, diagnostic);
    provider.root_source_file = patched.join(b.allocator, "root.zig") catch @panic("out of memory");
    return provider;
}

fn replaceOnce(b: *std.Build, source: []const u8, before: []const u8, after: []const u8) []const u8 {
    if (std.mem.count(u8, source, before) != 1) std.debug.panic("pinned provider patch must match once: {s}", .{before});
    return std.mem.replaceOwned(u8, b.allocator, source, before, after) catch @panic("out of memory");
}

fn http2WithManualCredit(b: *std.Build, dependency: *std.Build.Dependency) *std.Build.Module {
    const provider = dependency.module("httpx");
    const path = "src/protocols/http2/connection.zig";
    const client_path = "src/client/requestBuilder.zig";
    b.dependOnFileContents(dependency.path(path));
    b.dependOnFileContents(dependency.path(client_path));
    const dir = dependency.builder.root.openDir(b.graph.io, "src/protocols/http2", .{}) catch @panic("cannot open pinned HTTP/2 sources");
    defer dir.close(b.graph.io);
    const original = dir.readFileAlloc(b.graph.io, "connection.zig", b.allocator, .limited(1 << 20)) catch @panic("cannot read pinned HTTP/2 connection source");
    const option = replaceOnce(b, original, "    connRecvPending: i64 = 0,",
        \\    connRecvPending: i64 = 0,
        \\    manualStreamCredit: bool = false,
    );
    const padding = replaceOnce(b, option, "        st.onRecvData(endStream) catch |e| switch (e) {",
        \\        if (self.manualStreamCredit and !endStream and flowLen > data.len) {
        \\            const padding: u31 = @intCast(flowLen - data.len);
        \\            try frameMod.writeWindowUpdate(&self.outbound, self.allocator, sid, padding);
        \\            st.recvWindow += padding;
        \\            st.recvPending -= padding;
        \\        }
        \\        st.onRecvData(endStream) catch |e| switch (e) {
    );
    const manual = replaceOnce(
        b,
        padding,
        "        if (self.streamPtr(sid)) |st| {\n            const half: i64 =",
        "        if (self.manualStreamCredit) return;\n        if (self.streamPtr(sid)) |st| {\n            const half: i64 =",
    );
    const callbacks = replaceOnce(b, manual, "    fn resetStream(self: *Session, sid: u31, code: ErrorCode) !void {",
        \\    fn resetStream(self: *Session, sid: u31, code: ErrorCode) !void {
        \\        if (self.cbs.onReset) |callback| callback(self.cbs.ctx, sid, @backingInt(code));
    );
    const client_dir = dependency.builder.root.openDir(b.graph.io, "src/client", .{}) catch @panic("cannot open pinned HTTP client sources");
    defer client_dir.close(b.graph.io);
    const client_original = client_dir.readFileAlloc(b.graph.io, "requestBuilder.zig", b.allocator, .limited(2 << 20)) catch @panic("cannot read pinned HTTP client source");
    const client_native = replaceOnce(b, client_original,
        "const wantNative = opts.clientCertPem != null and resolvedVer != .http2;",
        "// K3s Go TLS can require HelloRetryRequest; std TLS client does not support it.\n            const wantNative = resolvedVer != .http2;",
    );
    const client_tls_errors = replaceOnce(b, client_native,
        "            .tls => |t| t.read(buf) catch return error.ReadFailed,",
        \\            .tls => |t| t.read(buf) catch |err| {
        \\                std.log.warn("HTTPX TLS {s} read failed: {s}", .{ @tagName(t.backend), @errorName(err) });
        \\                return error.ReadFailed;
        \\            },
    );
    const client_handshake_errors = replaceOnce(b, client_tls_errors,
        "                .allowTruncation = opts.allowTruncation,\n            }) catch |err| {\n                return mapNativeTlsError(err);\n            };",
        "                .allowTruncation = opts.allowTruncation,\n            }) catch |err| {\n                std.log.warn(\"HTTPX TLS handshake failed: {s}\", .{@errorName(err)});\n                return mapNativeTlsError(err);\n            };",
    );
    const sources = b.addWriteFiles();
    const patched = sources.addCopyDirectory(dependency.path("src"), "src", .{ .exclude_extensions = &.{
        "protocols/http2/connection.zig",
        "protocols\\http2\\connection.zig",
        "client/requestBuilder.zig",
        "client\\requestBuilder.zig",
    } });
    _ = sources.add(path, callbacks);
    _ = sources.add(client_path, client_handshake_errors);
    provider.root_source_file = patched.path(b, "httpx.zig");
    return provider;
}

fn addModuleTest(
    b: *std.Build,
    test_step: ?*std.Build.Step,
    target: std.Build.ResolvedTarget,
    mod: *std.Build.Module,
    path: []const u8,
    filters: []const []const u8,
) *std.Build.Step.Compile {
    const test_mod = b.createModule(.{
        .root_source_file = b.path(path),
        .target = target,
        .imports = &.{.{ .name = "seimbang", .module = mod }},
    });
    const t = b.addTest(.{ .root_module = test_mod, .filters = filters });
    if (test_step) |s| s.dependOn(&b.addRunArtifact(t).step);
    return t;
}
