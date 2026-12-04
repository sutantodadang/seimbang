//! Atomic generation application: duplicates, stale updates, rejection, rollback.
const std = @import("std");
const thebalancer = @import("thebalancer");
const config = thebalancer.config;
const snapshots = thebalancer.config_store;

const allocator = std.testing.allocator;
const io = std.testing.io;

fn makeSnapshot(text: []const u8, generation: u64) !*snapshots.Snapshot {
    const cfg = try config.parseWithDiag(allocator, text);
    return snapshots.Snapshot.create(allocator, io, cfg, generation);
}

fn configText(port: u16, path_prefix: []const u8) ![]u8 {
    return std.fmt.allocPrint(allocator,
        \\{{"listeners":[{{"name":"web","address":"127.0.0.1:0"}}],
        \\"routes":[{{"listener":"web","path_prefix":"{s}","backends":[{{"group":"origin"}}]}}],
        \\"backend_groups":[{{"name":"origin","endpoints":["127.0.0.1:{d}"]}}]}}
    , .{ path_prefix, port });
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
