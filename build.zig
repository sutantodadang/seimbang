const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const filter = b.option([]const u8, "test-filter", "Only run tests whose name contains this text");
    const filters: []const []const u8 = if (filter) |f| &.{f} else &.{};

    const mod = b.addModule("thebalancer", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
    });
    if (target.result.os.tag == .linux) {
        if (b.lazyDependency("zig_tls", .{ .target = target, .optimize = optimize })) |tls| {
            mod.addImport("zig_tls", tls.module("tls"));
        }
    }

    const exe = b.addExecutable(.{
        .name = "thebalancer",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "thebalancer", .module = mod },
            },
        }),
    });
    b.installArtifact(exe);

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

    // test-proxy starts the built binary from zig-out/bin on loopback.
    const proxy_mod = addModuleTest(b, null, target, mod, "tests/proxy_test.zig", filters);
    const proxy_step = b.step("test-proxy", "Run black-box proxy tests against the built binary");
    const proxy_run = b.addRunArtifact(proxy_mod);
    proxy_run.setCwd(b.path("."));
    proxy_run.step.dependOn(b.getInstallStep());
    proxy_step.dependOn(&proxy_run.step);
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
        .imports = &.{.{ .name = "thebalancer", .module = mod }},
    });
    const t = b.addTest(.{ .root_module = test_mod, .filters = filters });
    if (test_step) |s| s.dependOn(&b.addRunArtifact(t).step);
    return t;
}
