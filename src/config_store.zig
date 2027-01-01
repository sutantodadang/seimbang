//! Atomic configuration generations shared by workers and reloads.
const std = @import("std");
const Io = std.Io;
const config = @import("config.zig");
const route = @import("route.zig");
const health = @import("health.zig");
const tls = @import("tls.zig");

pub const Generation = u64;

pub const Snapshot = struct {
    generation: Generation,
    source_hash: u64,
    config: config.Config,
    table: route.RouteTable,
    registry: health.Registry,
    tls_material: tls.Material,
    refs: std.atomic.Value(u32),
    retired: std.atomic.Value(bool),

    pub fn create(allocator: std.mem.Allocator, io: Io, cfg: config.Config, generation: Generation) !*Snapshot {
        var owned_config = cfg;
        const snap = try allocator.create(Snapshot);
        errdefer allocator.destroy(snap);
        const table = try route.RouteTable.compile(allocator, &owned_config);
        errdefer {
            var t = table;
            t.deinit();
        }
        var registry = try health.Registry.init(allocator, owned_config.groups);
        errdefer registry.deinit(allocator);
        const tls_material = try tls.Material.prepare(allocator, io, &owned_config);
        snap.* = .{
            .generation = generation,
            .source_hash = cfg.source_hash,
            .config = owned_config,
            .table = table,
            .registry = registry,
            .tls_material = tls_material,
            .refs = .init(1),
            .retired = .init(false),
        };
        return snap;
    }

    pub fn destroy(self: *Snapshot, allocator: std.mem.Allocator) void {
        self.tls_material.deinit();
        self.registry.deinit(allocator);
        self.table.deinit();
        self.config.deinit();
        allocator.destroy(self);
    }
};

pub const Rejection = struct {
    active_generation: Generation,
    generation: ?Generation,
    reason: []const u8,
};

pub const ApplyResult = union(enum) {
    applied: Generation,
    duplicate: Generation,
    stale: Generation,
    rejected: Rejection,
};

pub const Status = struct {
    active_generation: Generation,
    rejected: bool,
    rejected_generation: ?Generation,
    reason_buffer: [256]u8,
    reason_len: usize,

    pub fn reason(self: *const Status) []const u8 {
        return self.reason_buffer[0..self.reason_len];
    }
};

/// Owns the active snapshot plus snapshots pinned by in-flight exchanges.
/// `apply` takes ownership only when it returns `.applied`.
pub const Store = struct {
    allocator: std.mem.Allocator,
    io: Io,
    mutex: Io.Mutex = .init,
    active: *Snapshot,
    retired: std.ArrayList(*Snapshot) = .empty,
    last_rejected_generation: ?Generation = null,
    reason_buffer: [256]u8 = @splat(0),
    reason_len: usize = 0,

    pub fn init(allocator: std.mem.Allocator, io: Io, snap: *Snapshot) Store {
        return .{ .allocator = allocator, .io = io, .active = snap };
    }

    pub fn deinit(self: *Store) void {
        self.active.destroy(self.allocator);
        for (self.retired.items) |snap| snap.destroy(self.allocator);
        self.retired.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn acquire(self: *Store) *Snapshot {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        _ = self.active.refs.fetchAdd(1, .monotonic);
        return self.active;
    }

    pub fn release(self: *Store, snap: *Snapshot) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (snap.refs.fetchSub(1, .acq_rel) != 1) return;
        if (!snap.retired.load(.acquire)) return;
        for (self.retired.items, 0..) |candidate, i| {
            if (candidate == snap) {
                _ = self.retired.swapRemove(i);
                snap.destroy(self.allocator);
                return;
            }
        }
    }

    pub fn apply(self: *Store, candidate: *Snapshot) ApplyResult {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (candidate.generation == self.active.generation) {
            if (candidate.source_hash == self.active.source_hash) return .{ .duplicate = candidate.generation };
            const reason = "same generation with different content";
            self.recordRejectionLocked(candidate.generation, reason);
            return .{ .rejected = .{
                .active_generation = self.active.generation,
                .generation = candidate.generation,
                .reason = reason,
            } };
        }
        if (candidate.generation < self.active.generation) {
            self.recordRejectionLocked(candidate.generation, "older than the active generation");
            return .{ .stale = self.active.generation };
        }
        if (!sameStartupSettings(&self.active.config, &candidate.config)) {
            const reason = "restart required: listeners or workers changed";
            self.recordRejectionLocked(candidate.generation, reason);
            return .{ .rejected = .{
                .active_generation = self.active.generation,
                .generation = candidate.generation,
                .reason = reason,
            } };
        }

        const previous = self.active;
        candidate.registry.inherit(&previous.registry, previous.config.groups, candidate.config.groups);
        previous.retired.store(true, .release);
        if (previous.refs.fetchSub(1, .acq_rel) != 1) {
            self.retired.append(self.allocator, previous) catch {
                _ = previous.refs.fetchAdd(1, .monotonic);
                previous.retired.store(false, .release);
                const reason = "out of memory retiring the active generation";
                self.recordRejectionLocked(candidate.generation, reason);
                return .{ .rejected = .{
                    .active_generation = self.active.generation,
                    .generation = candidate.generation,
                    .reason = reason,
                } };
            };
        } else {
            previous.destroy(self.allocator);
        }
        self.active = candidate;
        self.last_rejected_generation = null;
        self.reason_len = 0;
        return .{ .applied = candidate.generation };
    }

    /// Records a candidate that failed validation before becoming a snapshot.
    pub fn rejectInvalid(self: *Store, generation: ?Generation, why: []const u8) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.recordRejectionLocked(generation, why);
    }

    fn recordRejectionLocked(self: *Store, generation: ?Generation, why: []const u8) void {
        self.last_rejected_generation = generation;
        const n = @min(why.len, self.reason_buffer.len);
        @memcpy(self.reason_buffer[0..n], why[0..n]);
        self.reason_len = n;
    }

    pub fn status(self: *Store) Status {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return .{
            .active_generation = self.active.generation,
            .rejected = self.last_rejected_generation != null,
            .rejected_generation = self.last_rejected_generation,
            .reason_buffer = self.reason_buffer,
            .reason_len = self.reason_len,
        };
    }
};

fn sameStartupSettings(a: *const config.Config, b: *const config.Config) bool {
    if (a.listeners.len != b.listeners.len) return false;
    if (a.workers != b.workers) return false;
    if ((a.admin == null) != (b.admin == null) or (a.probe == null) != (b.probe == null) or (a.control == null) != (b.control == null)) return false;
    if (a.admin) |x| {
        const y = b.admin.?;
        if (!std.mem.eql(u8, x.host, y.host) or x.port != y.port) return false;
    }
    if (a.probe) |x| {
        const y = b.probe.?;
        if (!std.mem.eql(u8, x.host, y.host) or x.port != y.port) return false;
    }
    if (a.control) |x| {
        if (!std.mem.eql(u8, x.socket, b.control.?.socket)) return false;
    }
    for (a.listeners, b.listeners) |x, y| {
        if (!std.mem.eql(u8, x.name, y.name)) return false;
        if (!std.mem.eql(u8, x.host, y.host)) return false;
        if (x.port != y.port) return false;
        if (x.h2c != y.h2c) return false;
        if (x.tls and !y.tls) return false;
    }
    return true;
}
