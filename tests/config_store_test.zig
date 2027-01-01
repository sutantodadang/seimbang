//! Atomic generation application: duplicates, stale updates, rejection, rollback.
const std = @import("std");
const seimbang = @import("seimbang");
const config = seimbang.config;
const snapshots = seimbang.config_store;

const allocator = std.testing.allocator;
const io = std.testing.io;

fn makeSnapshot(text: []const u8, generation: u64) !*snapshots.Snapshot {
    const cfg = try config.parseWithDiag(allocator, text);
    return snapshots.Snapshot.create(allocator, io, cfg, generation);
}

fn makeManagedSnapshot(text: []const u8, generation: u64) !*snapshots.Snapshot {
    const cfg = try config.parseManaged(allocator, text);
    return snapshots.Snapshot.create(allocator, io, cfg, generation);
}

fn configText(port: u16, path_prefix: []const u8) ![]u8 {
    return std.fmt.allocPrint(allocator,
        \\{{"listeners":[{{"name":"web","address":"127.0.0.1:0"}}],
        \\"routes":[{{"listener":"web","path_prefix":"{s}","backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:{d}"]}}]}}
    , .{ path_prefix, port });
}

fn configTextWithStartup(admin_port: u16, control_socket: []const u8) ![]u8 {
    return std.fmt.allocPrint(allocator,
        \\{{"listeners":[{{"name":"web","address":"127.0.0.1:8080"}}],
        \\"routes":[{{"listener":"web","backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:8081"]}}],
        \\"admin":{{"address":"127.0.0.1:{d}"}},"control":{{"socket":"{s}"}}}}
    , .{ admin_port, control_socket });
}

test "duplicate generation is idempotent" {
    const text = try configText(1, "/");
    defer allocator.free(text);
    var store = snapshots.Store.init(allocator, io, try makeSnapshot(text, 1));
    defer store.deinit();

    const duplicate = try makeSnapshot(text, 1);
    defer duplicate.destroy(allocator);
    const result = store.apply(duplicate);
    try std.testing.expectEqual(@as(u64, 1), result.duplicate);
    try std.testing.expectEqual(@as(u64, 1), store.status().active_generation);
}

test "same generation with different content rejects" {
    const text = try configText(1, "/");
    defer allocator.free(text);
    var store = snapshots.Store.init(allocator, io, try makeSnapshot(text, 1));
    defer store.deinit();

    const other = try configText(2, "/v1");
    defer allocator.free(other);
    const candidate = try makeSnapshot(other, 1);
    defer candidate.destroy(allocator);
    const result = store.apply(candidate);
    try std.testing.expectEqual(@as(u64, 1), result.rejected.active_generation);
    try std.testing.expect(store.status().rejected);
    try std.testing.expectEqual(@as(u64, 1), store.status().active_generation);
}

test "old generation rejects and active stays" {
    const text = try configText(1, "/");
    defer allocator.free(text);
    var store = snapshots.Store.init(allocator, io, try makeSnapshot(text, 2));
    defer store.deinit();

    const candidate = try makeSnapshot(text, 1);
    defer candidate.destroy(allocator);
    const result = store.apply(candidate);
    try std.testing.expectEqual(@as(u64, 2), result.stale);
    try std.testing.expectEqual(@as(u64, 2), store.status().active_generation);
}

test "listener and control addresses require restart" {
    const initial_text = try configTextWithStartup(9000, "/tmp/seimbang-control-a.sock");
    defer allocator.free(initial_text);
    var store = snapshots.Store.init(allocator, io, try makeSnapshot(initial_text, 1));
    defer store.deinit();

    const moved_admin_text = try configTextWithStartup(9001, "/tmp/seimbang-control-a.sock");
    defer allocator.free(moved_admin_text);
    const moved_admin = try makeSnapshot(moved_admin_text, 2);
    defer moved_admin.destroy(allocator);
    try std.testing.expect(std.meta.activeTag(store.apply(moved_admin)) == .rejected);

    const moved_control_text = try configTextWithStartup(9000, "/tmp/seimbang-control-b.sock");
    defer allocator.free(moved_control_text);
    const moved_control = try makeSnapshot(moved_control_text, 3);
    defer moved_control.destroy(allocator);
    try std.testing.expect(std.meta.activeTag(store.apply(moved_control)) == .rejected);
    try std.testing.expectEqual(@as(u64, 1), store.status().active_generation);
}

test "managed TLS listener cannot downgrade to plaintext" {
    const tls_config =
        \\{"listeners":[{"name":"secure","address":"127.0.0.1:8443","tls":true}],"routes":[],"backend_groups":[],"control":{"socket":"/tmp/seimbang.sock"}}
    ;
    const no_certificate =
        \\{"listeners":[{"name":"secure","address":"127.0.0.1:8443","tls":true}],"routes":[],"backend_groups":[],"control":{"socket":"/tmp/seimbang.sock"}}
    ;
    const plaintext =
        \\{"listeners":[{"name":"secure","address":"127.0.0.1:8443"}],"routes":[],"backend_groups":[],"control":{"socket":"/tmp/seimbang.sock"}}
    ;
    var store = snapshots.Store.init(allocator, io, try makeManagedSnapshot(tls_config, 1));
    defer store.deinit();
    const withdrawn = try makeManagedSnapshot(no_certificate, 2);
    try std.testing.expect(std.meta.activeTag(store.apply(withdrawn)) == .applied);
    const downgrade = try makeManagedSnapshot(plaintext, 3);
    defer downgrade.destroy(allocator);
    try std.testing.expect(std.meta.activeTag(store.apply(downgrade)) == .rejected);
    try std.testing.expect(store.acquire().config.listeners[0].tls);
}

test "invalid route retains the active generation" {
    const text = try configText(1, "/");
    defer allocator.free(text);
    var store = snapshots.Store.init(allocator, io, try makeSnapshot(text, 1));
    defer store.deinit();

    const bad =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\ "routes":[{"listener":"web","path_prefix":"/","backends":[{"group":"missing"}]}],
        \\ "backend_groups":[{"name":"origin","endpoints":["127.0.0.1:1"]}]}
    ;
    _ = config.parseWithDiag(allocator, bad) catch {};
    store.rejectInvalid(2, config.lastError());
    const status = store.status();
    try std.testing.expectEqual(@as(u64, 1), status.active_generation);
    try std.testing.expect(status.rejected);
    try std.testing.expectEqual(@as(?u64, 2), status.rejected_generation);
    try std.testing.expect(std.mem.indexOf(u8, status.reason(), "unknown backend_group") != null);
}

test "rollback content uses a newer generation" {
    const text_a = try configText(1, "/");
    defer allocator.free(text_a);
    const text_b = try configText(2, "/v1");
    defer allocator.free(text_b);

    var store = snapshots.Store.init(allocator, io, try makeSnapshot(text_a, 1));
    defer store.deinit();

    const forward = try makeSnapshot(text_b, 2);
    try std.testing.expectEqual(@as(u64, 2), store.apply(forward).applied);

    const rollback = try makeSnapshot(text_a, 3);
    try std.testing.expectEqual(@as(u64, 3), store.apply(rollback).applied);
    try std.testing.expectEqualStrings("/", store.acquire().config.routes[0].path_prefix);
}

test "reload keeps endpoint eligibility for unchanged health-checked groups" {
    const text =
        \\{"listeners":[{"name":"web","address":"127.0.0.1:0"}],
        \\"routes":[{"listener":"web","path_prefix":"/","backends":[{"group":"origin"}]}],
        \\"backend_groups":[{"name":"origin","endpoints":["127.0.0.1:1"],"health":{"path":"/","interval_ms":1000}}]}
    ;
    var store = snapshots.Store.init(allocator, io, try makeSnapshot(text, 1));
    defer store.deinit();
    const first = store.acquire();
    first.registry.setConfigured(0, 0, true);
    first.registry.markSuccess(0, 0);
    first.registry.tick(1000);
    store.release(first);

    const next = try makeSnapshot(text, 2);
    try std.testing.expectEqual(@as(u64, 2), store.apply(next).applied);
    const reloaded = store.acquire();
    defer store.release(reloaded);
    reloaded.registry.tick(1000);
    try std.testing.expect(reloaded.registry.eligibleEndpoint(0, 0));
}

test "a pinned snapshot survives its generation being replaced" {
    const text_a = try configText(1, "/");
    defer allocator.free(text_a);
    const text_b = try configText(2, "/v1");
    defer allocator.free(text_b);

    var store = snapshots.Store.init(allocator, io, try makeSnapshot(text_a, 1));
    defer store.deinit();
    const pinned = store.acquire();
    defer store.release(pinned);

    const next = try makeSnapshot(text_b, 2);
    try std.testing.expectEqual(@as(u64, 2), store.apply(next).applied);
    // The stream still reads the generation it started on.
    try std.testing.expectEqualStrings("/", pinned.config.routes[0].path_prefix);
    try std.testing.expectEqualStrings("/v1", store.acquire().config.routes[0].path_prefix);
}
