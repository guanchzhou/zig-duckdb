const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const types = @import("types.zig");

const Error = errors.Error;
const TypeId = types.TypeId;
const LogicalTypeDesc = types.LogicalTypeDesc;

comptime {
    std.debug.assert(@sizeOf(types.Date) == @sizeOf(c.duckdb_date) and @alignOf(types.Date) == @alignOf(c.duckdb_date));
    std.debug.assert(@sizeOf(types.Time) == @sizeOf(c.duckdb_time) and @alignOf(types.Time) == @alignOf(c.duckdb_time));
    std.debug.assert(@sizeOf(types.Timestamp) == @sizeOf(c.duckdb_timestamp) and @alignOf(types.Timestamp) == @alignOf(c.duckdb_timestamp));
    std.debug.assert(@sizeOf(types.Interval) == @sizeOf(c.duckdb_interval) and @alignOf(types.Interval) == @alignOf(c.duckdb_interval));
}

/// Safe, zero-copy columnar view over a `VARCHAR` or `BLOB` `duckdb_vector`.
/// Eliminates per-row type switching while hiding raw `duckdb_string_t` pointer casts.
pub const StringColumnView = struct {
    entries: [*]const c.duckdb_string_t,
    validity: ?[*]const u64,
    len: usize,

    pub inline fn isValid(self: StringColumnView, row: usize) bool {
        const mask = self.validity orelse return true;
        const word = mask[row >> 6];
        const bit: u6 = @truncate(row & 63);
        return (word & (@as(u64, 1) << bit)) != 0;
    }

    pub inline fn isNull(self: StringColumnView, row: usize) bool {
        return !self.isValid(row);
    }

    /// Unchecked zero-copy slice access for tight `0..chunk.row_count` loops on non-NULL columns.
    pub inline fn getUnchecked(self: StringColumnView, row: usize) []const u8 {
        return types.sliceDuckString(&self.entries[row]);
    }

    /// Bounds- and NULL-checked zero-copy string slice at `row`.
    pub inline fn get(self: StringColumnView, row: usize) Error![]const u8 {
        if (row >= self.len) return Error.RowOutOfBounds;
        if (!self.isValid(row)) return Error.NullValue;
        return types.sliceDuckString(&self.entries[row]);
    }

    /// Bounds-checked optional string slice at `row` (`null` when SQL `NULL`).
    pub inline fn getOptional(self: StringColumnView, row: usize) Error!?[]const u8 {
        if (row >= self.len) return Error.RowOutOfBounds;
        if (!self.isValid(row)) return null;
        return types.sliceDuckString(&self.entries[row]);
    }
};

/// Zero-copy columnar view over a single `duckdb_vector` (or nested child vector) within a `DataChunk`.
///
/// Hot-loop callers can grab raw typed slices directly via `slice(i64)` / `strings()` + `validityMask()`,
/// while ergonomic callers can read individual cells or nested `LIST` / `STRUCT` / `MAP` / `ARRAY` values.
pub const VectorView = struct {
    desc: *const LogicalTypeDesc,
    raw_vec: c.duckdb_vector = null,
    data_ptr: ?*const anyopaque = null,
    validity: ?[*]const u64 = null,
    len: usize = 0,
    children: []VectorView = &.{},

    pub fn initTree(arena: std.mem.Allocator, desc: *const LogicalTypeDesc) Error!VectorView {
        return switch (desc.*) {
            .scalar, .decimal, .@"enum" => .{ .desc = desc },
            .list => |child_desc| blk: {
                const kids = arena.alloc(VectorView, 1) catch return Error.OutOfMemory;
                kids[0] = try initTree(arena, child_desc);
                break :blk .{ .desc = desc, .children = kids };
            },
            .array => |arr| blk: {
                const kids = arena.alloc(VectorView, 1) catch return Error.OutOfMemory;
                kids[0] = try initTree(arena, arr.child);
                break :blk .{ .desc = desc, .children = kids };
            },
            .@"struct" => |st| blk: {
                const kids = arena.alloc(VectorView, st.field_types.len) catch return Error.OutOfMemory;
                for (st.field_types, 0..) |*ft, idx| {
                    kids[idx] = try initTree(arena, ft);
                }
                break :blk .{ .desc = desc, .children = kids };
            },
            .map => |m| blk: {
                const kids = arena.alloc(VectorView, 1) catch return Error.OutOfMemory;
                kids[0] = try initTree(arena, m.entry_struct);
                break :blk .{ .desc = desc, .children = kids };
            },
        };
    }

    pub fn bind(self: *VectorView, raw_vec: c.duckdb_vector, row_count: usize) void {
        self.raw_vec = raw_vec;
        self.data_ptr = c.duckdb_vector_get_data(raw_vec);
        const mask = c.duckdb_vector_get_validity(raw_vec);
        self.validity = if (mask != null) @ptrCast(mask) else null;
        self.len = row_count;

        switch (self.desc.*) {
            .scalar, .decimal, .@"enum" => {},
            .list, .map => {
                const child_vec = c.duckdb_list_vector_get_child(raw_vec);
                const child_len: usize = @intCast(c.duckdb_list_vector_get_size(raw_vec));
                self.children[0].bind(child_vec, child_len);
            },
            .array => |arr| {
                const child_vec = c.duckdb_array_vector_get_child(raw_vec);
                self.children[0].bind(child_vec, row_count * arr.size);
            },
            .@"struct" => {
                for (self.children, 0..) |*child, idx| {
                    const child_vec = c.duckdb_struct_vector_get_child(raw_vec, idx);
                    child.bind(child_vec, row_count);
                }
            },
        }
    }

    /// Fast inline bitmask check: returns true when `row` is non-NULL.
    pub inline fn isValid(self: *const VectorView, row: usize) bool {
        const mask = self.validity orelse return true;
        const word = mask[row >> 6];
        const bit: u6 = @truncate(row & 63);
        return (word & (@as(u64, 1) << bit)) != 0;
    }

    pub inline fn isNull(self: *const VectorView, row: usize) bool {
        return !self.isValid(row);
    }

    /// Raw 64-row validity bitmask words, or `null` when every row in the chunk is non-NULL.
    pub inline fn validityMask(self: *const VectorView) ?[]const u64 {
        const mask = self.validity orelse return null;
        const word_count = (self.len + 63) / 64;
        return mask[0..word_count];
    }

    /// Direct zero-copy slice over fixed-width primitive/temporal column buffers
    /// (`i64`, `i32`, `f64`, `bool`, `Date`, `Time`, `Timestamp`, `Interval`, etc.).
    /// Check `validityMask()` or `isValid(row)` alongside this slice when the column is nullable.
    pub fn slice(self: *const VectorView, comptime T: type) Error![]const T {
        if (!matchesRawSliceType(T, self.desc.*)) return Error.TypeMismatch;
        if (self.len == 0) return &.{};
        const raw = self.data_ptr orelse return &.{};
        const typed: [*]const T = @ptrCast(@alignCast(raw));
        return typed[0..self.len];
    }

    /// Obtain a zero-copy `StringColumnView` over a `VARCHAR` or `BLOB` vector.
    pub fn strings(self: *const VectorView) Error!StringColumnView {
        switch (self.desc.*) {
            .scalar => |id| if (id != .varchar and id != .blob) return Error.TypeMismatch,
            else => return Error.TypeMismatch,
        }
        const dummy: [1]c.duckdb_string_t = undefined;
        const entries: [*]const c.duckdb_string_t = if (self.len > 0 and self.data_ptr != null)
            @ptrCast(@alignCast(self.data_ptr.?))
        else
            &dummy;
        return .{
            .entries = entries,
            .validity = self.validity,
            .len = self.len,
        };
    }

    /// Read a typed value at `row`. Supports optional types (`?i64`, `?[]const u8`, etc.) for nullable columns.
    pub fn get(self: *const VectorView, comptime T: type, row: usize) Error!T {
        if (row >= self.len) return Error.RowOutOfBounds;

        if (@typeInfo(T) == .optional) {
            const Child = @typeInfo(T).optional.child;
            if (!self.isValid(row)) return null;
            return try self.getNonNull(Child, row);
        }

        if (!self.isValid(row)) return Error.NullValue;
        return self.getNonNull(T, row);
    }

    fn getNonNull(self: *const VectorView, comptime T: type, row: usize) Error!T {
        if (T == []const u8) {
            return switch (self.desc.*) {
                .scalar => |id| switch (id) {
                    .varchar, .blob => blk: {
                        const ptr: [*]const c.duckdb_string_t = @ptrCast(@alignCast(self.data_ptr.?));
                        break :blk types.sliceDuckString(&ptr[row]);
                    },
                    else => Error.TypeMismatch,
                },
                .@"enum" => |en| blk: {
                    const idx: usize = switch (en.storage) {
                        .utinyint => self.rawElem(u8, row),
                        .usmallint => self.rawElem(u16, row),
                        .uinteger => self.rawElem(u32, row),
                        else => return Error.TypeMismatch,
                    };
                    if (idx >= en.dictionary.len) return Error.RowOutOfBounds;
                    break :blk en.dictionary[idx];
                },
                else => Error.TypeMismatch,
            };
        }

        if (T == bool) {
            if (self.desc.typeId() != .boolean) return Error.TypeMismatch;
            return self.rawElem(bool, row);
        }
        if (T == i8) return if (self.desc.typeId() == .tinyint) self.rawElem(i8, row) else Error.TypeMismatch;
        if (T == i16) return if (self.desc.typeId() == .smallint) self.rawElem(i16, row) else Error.TypeMismatch;
        if (T == i32) {
            return switch (self.desc.typeId()) {
                .integer, .date => self.rawElem(i32, row),
                else => Error.TypeMismatch,
            };
        }
        if (T == i64) {
            return switch (self.desc.typeId()) {
                .bigint, .timestamp, .timestamp_tz, .timestamp_s, .timestamp_ms, .timestamp_ns, .time => self.rawElem(i64, row),
                .integer => @as(i64, self.rawElem(i32, row)),
                .smallint => @as(i64, self.rawElem(i16, row)),
                .tinyint => @as(i64, self.rawElem(i8, row)),
                else => Error.TypeMismatch,
            };
        }
        if (T == u8) return if (self.desc.typeId() == .utinyint) self.rawElem(u8, row) else Error.TypeMismatch;
        if (T == u16) return if (self.desc.typeId() == .usmallint) self.rawElem(u16, row) else Error.TypeMismatch;
        if (T == u32) return if (self.desc.typeId() == .uinteger) self.rawElem(u32, row) else Error.TypeMismatch;
        if (T == u64) {
            return switch (self.desc.typeId()) {
                .ubigint => self.rawElem(u64, row),
                .uinteger => @as(u64, self.rawElem(u32, row)),
                .usmallint => @as(u64, self.rawElem(u16, row)),
                .utinyint => @as(u64, self.rawElem(u8, row)),
                else => Error.TypeMismatch,
            };
        }
        if (T == f32) return if (self.desc.typeId() == .float) self.rawElem(f32, row) else Error.TypeMismatch;
        if (T == f64) {
            return switch (self.desc.*) {
                .scalar => |id| switch (id) {
                    .double => self.rawElem(f64, row),
                    .float => @as(f64, self.rawElem(f32, row)),
                    else => Error.TypeMismatch,
                },
                .decimal => (try self.getNonNull(types.Decimal, row)).toFloat64(),
                else => Error.TypeMismatch,
            };
        }
        if (T == i128) {
            if (self.desc.typeId() != .hugeint) return Error.TypeMismatch;
            return types.hugeintToI128(self.rawElem(c.duckdb_hugeint, row));
        }
        if (T == u128) {
            if (self.desc.typeId() != .uhugeint) return Error.TypeMismatch;
            return types.uhugeintToU128(self.rawElem(c.duckdb_uhugeint, row));
        }
        if (T == types.Date) {
            if (self.desc.typeId() != .date) return Error.TypeMismatch;
            return .{ .days = self.rawElem(c.duckdb_date, row).days };
        }
        if (T == types.Time) {
            if (self.desc.typeId() != .time) return Error.TypeMismatch;
            return .{ .micros = self.rawElem(c.duckdb_time, row).micros };
        }
        if (T == types.Timestamp) {
            return switch (self.desc.typeId()) {
                .timestamp, .timestamp_tz => .{ .micros = self.rawElem(c.duckdb_timestamp, row).micros },
                .timestamp_s => try types.Timestamp.fromUnixSeconds(self.rawElem(i64, row)),
                .timestamp_ms => try types.Timestamp.fromUnixMillis(self.rawElem(i64, row)),
                .timestamp_ns => types.Timestamp.fromUnixNanos(self.rawElem(i64, row)),
                else => Error.TypeMismatch,
            };
        }
        if (T == types.Interval) {
            if (self.desc.typeId() != .interval) return Error.TypeMismatch;
            const iv = self.rawElem(c.duckdb_interval, row);
            return .{ .months = iv.months, .days = iv.days, .micros = iv.micros };
        }
        if (T == types.Uuid) {
            if (self.desc.typeId() != .uuid) return Error.TypeMismatch;
            return types.Uuid.fromHugeint(self.rawElem(c.duckdb_hugeint, row));
        }
        if (T == types.Decimal) {
            return switch (self.desc.*) {
                .decimal => |d| .{
                    .width = d.width,
                    .scale = d.scale,
                    .unscaled = switch (d.storage) {
                        .smallint => @as(i128, self.rawElem(i16, row)),
                        .integer => @as(i128, self.rawElem(i32, row)),
                        .bigint => @as(i128, self.rawElem(i64, row)),
                        .hugeint => types.hugeintToI128(self.rawElem(c.duckdb_hugeint, row)),
                        else => return Error.TypeMismatch,
                    },
                },
                else => Error.TypeMismatch,
            };
        }
        if (T == ListSlice) return self.listAt(row);
        if (T == StructValue) return self.structAt(row);
        if (T == MapSlice) return self.mapAt(row);
        if (T == ArraySlice) return self.arrayAt(row);

        // Comptime Zig struct decoding from a DuckDB STRUCT column.
        if (@typeInfo(T) == .@"struct") {
            const st = @typeInfo(T).@"struct";
            const sv = try self.structAt(row);
            var out: T = undefined;
            inline for (st.field_names, st.field_types) |fname, FType| {
                const field_view = sv.fieldByName(fname) orelse return Error.ColumnOutOfBounds;
                @field(out, fname) = try field_view.col.get(FType, sv.row);
            }
            return out;
        }

        return Error.TypeMismatch;
    }

    pub fn listAt(self: *const VectorView, row: usize) Error!ListSlice {
        if (row >= self.len) return Error.RowOutOfBounds;
        if (!self.isValid(row)) return Error.NullValue;
        if (self.desc.* != .list) return Error.TypeMismatch;

        const entry = self.rawElem(c.duckdb_list_entry, row);
        return .{
            .child = &self.children[0],
            .offset = @intCast(entry.offset),
            .len = @intCast(entry.length),
        };
    }

    pub fn arrayAt(self: *const VectorView, row: usize) Error!ArraySlice {
        if (row >= self.len) return Error.RowOutOfBounds;
        if (!self.isValid(row)) return Error.NullValue;
        return switch (self.desc.*) {
            .array => |arr| .{
                .child = &self.children[0],
                .offset = row * arr.size,
                .len = arr.size,
            },
            else => Error.TypeMismatch,
        };
    }

    pub fn structAt(self: *const VectorView, row: usize) Error!StructValue {
        if (row >= self.len) return Error.RowOutOfBounds;
        if (!self.isValid(row)) return Error.NullValue;
        return switch (self.desc.*) {
            .@"struct" => |st| .{
                .field_names = st.field_names,
                .fields = self.children,
                .row = row,
            },
            else => Error.TypeMismatch,
        };
    }

    pub fn mapAt(self: *const VectorView, row: usize) Error!MapSlice {
        if (row >= self.len) return Error.RowOutOfBounds;
        if (!self.isValid(row)) return Error.NullValue;
        if (self.desc.* != .map) return Error.TypeMismatch;

        const entry = self.rawElem(c.duckdb_list_entry, row);
        const entry_struct = &self.children[0];
        return .{
            .keys = &entry_struct.children[0],
            .values = &entry_struct.children[1],
            .offset = @intCast(entry.offset),
            .len = @intCast(entry.length),
        };
    }

    inline fn rawElem(self: *const VectorView, comptime E: type, row: usize) E {
        const ptr: [*]const E = @ptrCast(@alignCast(self.data_ptr.?));
        return ptr[row];
    }
};

pub const ListSlice = struct {
    child: *const VectorView,
    offset: usize,
    len: usize,

    pub fn get(self: ListSlice, comptime T: type, idx: usize) Error!T {
        if (idx >= self.len) return Error.RowOutOfBounds;
        return self.child.get(T, self.offset + idx);
    }
};

pub const ArraySlice = struct {
    child: *const VectorView,
    offset: usize,
    len: usize,

    pub fn get(self: ArraySlice, comptime T: type, idx: usize) Error!T {
        if (idx >= self.len) return Error.RowOutOfBounds;
        return self.child.get(T, self.offset + idx);
    }
};

pub const StructField = struct {
    col: *const VectorView,
    row: usize,

    pub fn get(self: StructField, comptime T: type) Error!T {
        return self.col.get(T, self.row);
    }
};

pub const StructValue = struct {
    field_names: []const []const u8,
    fields: []const VectorView,
    row: usize,

    pub fn field(self: StructValue, idx: usize) Error!StructField {
        if (idx >= self.fields.len) return Error.ColumnOutOfBounds;
        return .{ .col = &self.fields[idx], .row = self.row };
    }

    pub fn fieldByName(self: StructValue, name: []const u8) ?StructField {
        for (self.field_names, 0..) |fname, idx| {
            if (std.ascii.eqlIgnoreCase(fname, name)) {
                return .{ .col = &self.fields[idx], .row = self.row };
            }
        }
        return null;
    }

    pub fn get(self: StructValue, comptime T: type, idx: usize) Error!T {
        const f = try self.field(idx);
        return f.get(T);
    }
};

pub const MapSlice = struct {
    keys: *const VectorView,
    values: *const VectorView,
    offset: usize,
    len: usize,

    pub fn key(self: MapSlice, comptime K: type, idx: usize) Error!K {
        if (idx >= self.len) return Error.RowOutOfBounds;
        return self.keys.get(K, self.offset + idx);
    }

    pub fn value(self: MapSlice, comptime V: type, idx: usize) Error!V {
        if (idx >= self.len) return Error.RowOutOfBounds;
        return self.values.get(V, self.offset + idx);
    }
};

fn matchesRawSliceType(comptime T: type, desc: LogicalTypeDesc) bool {
    const id = desc.typeId();
    if (T == bool) return id == .boolean;
    if (T == i8) return id == .tinyint;
    if (T == i16) return id == .smallint;
    if (T == i32) return id == .integer or id == .date;
    if (T == i64) {
        return id == .bigint or id == .timestamp or id == .timestamp_tz or
            id == .timestamp_s or id == .timestamp_ms or id == .timestamp_ns or id == .time;
    }
    if (T == u8) return id == .utinyint;
    if (T == u16) return id == .usmallint;
    if (T == u32) return id == .uinteger;
    if (T == u64) return id == .ubigint;
    if (T == f32) return id == .float;
    if (T == f64) return id == .double;
    if (T == types.Date) return id == .date;
    if (T == types.Time) return id == .time;
    if (T == types.Timestamp) return id == .timestamp or id == .timestamp_tz;
    if (T == types.Interval) return id == .interval;
    return false;
}

pub const StaticColumnBuffer = struct {
    vectors: []VectorView,
    descs: []LogicalTypeDesc,
    names: [][]const u8,
};

/// Optional caller-owned stack buffer for flat scalar queries so `StreamResult`
/// avoids all Zig heap allocations (`0 allocs, 0 bytes`) on hot paths.
pub fn StaticVectors(comptime N: usize) type {
    return struct {
        storage: [N]VectorView = undefined,
        descs: [N]LogicalTypeDesc = undefined,
        names: [N][]const u8 = undefined,

        pub fn slice(self: *@This(), count: usize) ?[]VectorView {
            if (count > N) return null;
            return self.storage[0..count];
        }

        pub fn buffer(self: *@This()) StaticColumnBuffer {
            return .{
                .vectors = &self.storage,
                .descs = &self.descs,
                .names = &self.names,
            };
        }
    };
}
