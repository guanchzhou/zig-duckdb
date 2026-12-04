const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const Error = errors.Error;

/// DuckDB DATE: days since 1970-01-01.
pub const Date = struct {
    days: i32,
};

/// DuckDB TIME: microseconds since 00:00:00.
pub const Time = struct {
    micros: i64,
};

/// DuckDB TIMESTAMP / TIMESTAMP_TZ: microseconds since 1970-01-01 00:00:00 UTC.
pub const Timestamp = struct {
    micros: i64,
};

/// DuckDB INTERVAL: months, days, and microseconds.
pub const Interval = struct {
    months: i32,
    days: i32,
    micros: i64,
};

/// DuckDB DECIMAL value with width and scale metadata.
pub const Decimal = struct {
    width: u8,
    scale: u8,
    /// Unscaled signed integer representation.
    unscaled: i128,

    pub fn toFloat64(self: Decimal) f64 {
        const num: f64 = @floatFromInt(self.unscaled);
        const denom = std.math.pow(f64, 10.0, @floatFromInt(self.scale));
        return num / denom;
    }
};

/// UUID stored in standard RFC 4122 16-byte big-endian order.
/// DuckDB stores UUIDs internally as `duckdb_hugeint` with the top bit flipped for signed sorting.
pub const Uuid = struct {
    bytes: [16]u8,

    pub fn fromHugeint(h: c.duckdb_hugeint) Uuid {
        const upper_flipped: u64 = @bitCast(h.upper ^ std.math.minInt(i64));
        var out: [16]u8 = undefined;
        std.mem.writeInt(u64, out[0..8], upper_flipped, .big);
        std.mem.writeInt(u64, out[8..16], h.lower, .big);
        return .{ .bytes = out };
    }

    pub fn toHugeint(self: Uuid) c.duckdb_hugeint {
        const upper_be = std.mem.readInt(u64, self.bytes[0..8], .big);
        const lower_be = std.mem.readInt(u64, self.bytes[8..16], .big);
        const upper_signed: i64 = @bitCast(upper_be ^ (@as(u64, 1) << 63));
        return .{
            .upper = upper_signed,
            .lower = lower_be,
        };
    }

    pub fn toUhugeint(self: Uuid) c.duckdb_uhugeint {
        return .{
            .upper = std.mem.readInt(u64, self.bytes[0..8], .big),
            .lower = std.mem.readInt(u64, self.bytes[8..16], .big),
        };
    }

    pub fn formatHex(self: Uuid) [36]u8 {
        const hex = "0123456789abcdef";
        var out: [36]u8 = undefined;
        var out_idx: usize = 0;
        for (self.bytes, 0..) |b, idx| {
            if (idx == 4 or idx == 6 or idx == 8 or idx == 10) {
                out[out_idx] = '-';
                out_idx += 1;
            }
            out[out_idx] = hex[b >> 4];
            out[out_idx + 1] = hex[b & 0x0f];
            out_idx += 2;
        }
        return out;
    }
};

pub fn hugeintToI128(h: c.duckdb_hugeint) i128 {
    return (@as(i128, h.upper) << 64) | @as(i128, h.lower);
}

pub fn i128ToHugeint(val: i128) c.duckdb_hugeint {
    const bits: u128 = @bitCast(val);
    return .{
        .upper = @bitCast(@as(u64, @truncate(bits >> 64))),
        .lower = @truncate(bits),
    };
}

pub fn uhugeintToU128(h: c.duckdb_uhugeint) u128 {
    return (@as(u128, h.upper) << 64) | @as(u128, h.lower);
}

pub fn u128ToUhugeint(val: u128) c.duckdb_uhugeint {
    return .{
        .upper = @truncate(val >> 64),
        .lower = @truncate(val),
    };
}

/// Zero-copy decode of DuckDB's 16-byte `duckdb_string_t`.
/// Strings <= 12 bytes live directly inside `raw.value.inlined.inlined` (no pointer chase);
/// strings > 12 bytes point directly into the chunk's string heap.
pub inline fn sliceDuckString(raw: *const c.duckdb_string_t) []const u8 {
    const len: usize = raw.value.inlined.length;
    if (len <= 12) {
        const ptr: [*]const u8 = @ptrCast(&raw.value.inlined.inlined);
        return ptr[0..len];
    }
    const ptr: [*]const u8 = @ptrCast(raw.value.pointer.ptr);
    return ptr[0..len];
}

pub const TypeId = enum {
    invalid,
    boolean,
    tinyint,
    smallint,
    integer,
    bigint,
    utinyint,
    usmallint,
    uinteger,
    ubigint,
    float,
    double,
    timestamp,
    date,
    time,
    interval,
    hugeint,
    uhugeint,
    varchar,
    blob,
    decimal,
    timestamp_s,
    timestamp_ms,
    timestamp_ns,
    @"enum",
    list,
    @"struct",
    map,
    array,
    uuid,
    @"union",
    bit,
    time_tz,
    timestamp_tz,

    pub fn fromDuckDb(raw: c.duckdb_type) TypeId {
        return switch (raw) {
            c.DUCKDB_TYPE_BOOLEAN => .boolean,
            c.DUCKDB_TYPE_TINYINT => .tinyint,
            c.DUCKDB_TYPE_SMALLINT => .smallint,
            c.DUCKDB_TYPE_INTEGER => .integer,
            c.DUCKDB_TYPE_BIGINT => .bigint,
            c.DUCKDB_TYPE_UTINYINT => .utinyint,
            c.DUCKDB_TYPE_USMALLINT => .usmallint,
            c.DUCKDB_TYPE_UINTEGER => .uinteger,
            c.DUCKDB_TYPE_UBIGINT => .ubigint,
            c.DUCKDB_TYPE_FLOAT => .float,
            c.DUCKDB_TYPE_DOUBLE => .double,
            c.DUCKDB_TYPE_TIMESTAMP => .timestamp,
            c.DUCKDB_TYPE_DATE => .date,
            c.DUCKDB_TYPE_TIME => .time,
            c.DUCKDB_TYPE_INTERVAL => .interval,
            c.DUCKDB_TYPE_HUGEINT => .hugeint,
            c.DUCKDB_TYPE_UHUGEINT => .uhugeint,
            c.DUCKDB_TYPE_VARCHAR => .varchar,
            c.DUCKDB_TYPE_BLOB => .blob,
            c.DUCKDB_TYPE_DECIMAL => .decimal,
            c.DUCKDB_TYPE_TIMESTAMP_S => .timestamp_s,
            c.DUCKDB_TYPE_TIMESTAMP_MS => .timestamp_ms,
            c.DUCKDB_TYPE_TIMESTAMP_NS => .timestamp_ns,
            c.DUCKDB_TYPE_ENUM => .@"enum",
            c.DUCKDB_TYPE_LIST => .list,
            c.DUCKDB_TYPE_STRUCT => .@"struct",
            c.DUCKDB_TYPE_MAP => .map,
            c.DUCKDB_TYPE_ARRAY => .array,
            c.DUCKDB_TYPE_UUID => .uuid,
            c.DUCKDB_TYPE_UNION => .@"union",
            c.DUCKDB_TYPE_BIT => .bit,
            c.DUCKDB_TYPE_TIME_TZ => .time_tz,
            c.DUCKDB_TYPE_TIMESTAMP_TZ => .timestamp_tz,
            else => .invalid,
        };
    }
};

/// Recursive metadata descriptor for scalar and nested (`LIST`, `STRUCT`, `MAP`, `ARRAY`, `DECIMAL`, `ENUM`) columns.
/// Allocated inside a result's or appender's arena so cleanup is O(1) with zero leaked `duckdb_logical_type` handles.
pub const LogicalTypeDesc = union(enum) {
    scalar: TypeId,
    decimal: struct {
        width: u8,
        scale: u8,
        storage: TypeId,
    },
    @"enum": struct {
        storage: TypeId,
        dictionary: []const []const u8,
    },
    list: *const LogicalTypeDesc,
    array: struct {
        child: *const LogicalTypeDesc,
        size: usize,
    },
    @"struct": struct {
        field_names: []const []const u8,
        field_types: []const LogicalTypeDesc,
    },
    map: struct {
        /// Underlying DuckDB `MAP` is physically a `LIST<STRUCT<key, value>>`.
        entry_struct: *const LogicalTypeDesc,
        key: *const LogicalTypeDesc,
        value: *const LogicalTypeDesc,
    },

    /// Inspect `lt` into `arena` and immediately destroy `lt` when `destroy_handle` is true.
    pub fn fromLogicalType(
        arena: std.mem.Allocator,
        lt_in: c.duckdb_logical_type,
        destroy_handle: bool,
    ) Error!LogicalTypeDesc {
        var lt = lt_in;
        defer if (destroy_handle) c.duckdb_destroy_logical_type(&lt);

        const id = TypeId.fromDuckDb(c.duckdb_get_type_id(lt));
        return switch (id) {
            .decimal => .{
                .decimal = .{
                    .width = c.duckdb_decimal_width(lt),
                    .scale = c.duckdb_decimal_scale(lt),
                    .storage = TypeId.fromDuckDb(c.duckdb_decimal_internal_type(lt)),
                },
            },
            .@"enum" => blk: {
                const count: usize = c.duckdb_enum_dictionary_size(lt);
                const dict = arena.alloc([]const u8, count) catch return Error.OutOfMemory;
                for (0..count) |idx| {
                    const raw_str = c.duckdb_enum_dictionary_value(lt, idx);
                    defer c.duckdb_free(raw_str);
                    dict[idx] = arena.dupe(u8, std.mem.span(raw_str)) catch return Error.OutOfMemory;
                }
                break :blk .{
                    .@"enum" = .{
                        .storage = TypeId.fromDuckDb(c.duckdb_enum_internal_type(lt)),
                        .dictionary = dict,
                    },
                };
            },
            .list => blk: {
                const child_lt = c.duckdb_list_type_child_type(lt);
                const child_ptr = arena.create(LogicalTypeDesc) catch {
                    var tmp = child_lt;
                    c.duckdb_destroy_logical_type(&tmp);
                    return Error.OutOfMemory;
                };
                child_ptr.* = try fromLogicalType(arena, child_lt, true);
                break :blk .{ .list = child_ptr };
            },
            .array => blk: {
                const size: usize = @intCast(c.duckdb_array_type_array_size(lt));
                const child_lt = c.duckdb_array_type_child_type(lt);
                const child_ptr = arena.create(LogicalTypeDesc) catch {
                    var tmp = child_lt;
                    c.duckdb_destroy_logical_type(&tmp);
                    return Error.OutOfMemory;
                };
                child_ptr.* = try fromLogicalType(arena, child_lt, true);
                break :blk .{ .array = .{ .child = child_ptr, .size = size } };
            },
            .@"struct" => blk: {
                const count: usize = @intCast(c.duckdb_struct_type_child_count(lt));
                const names = arena.alloc([]const u8, count) catch return Error.OutOfMemory;
                const fields = arena.alloc(LogicalTypeDesc, count) catch return Error.OutOfMemory;
                for (0..count) |idx| {
                    const raw_name = c.duckdb_struct_type_child_name(lt, idx);
                    defer c.duckdb_free(raw_name);
                    names[idx] = arena.dupe(u8, std.mem.span(raw_name)) catch return Error.OutOfMemory;
                    const child_lt = c.duckdb_struct_type_child_type(lt, idx);
                    fields[idx] = try fromLogicalType(arena, child_lt, true);
                }
                break :blk .{ .@"struct" = .{ .field_names = names, .field_types = fields } };
            },
            .map => blk: {
                const entry_lt = c.duckdb_list_type_child_type(lt);
                const entry_ptr = arena.create(LogicalTypeDesc) catch {
                    var tmp = entry_lt;
                    c.duckdb_destroy_logical_type(&tmp);
                    return Error.OutOfMemory;
                };
                entry_ptr.* = try fromLogicalType(arena, entry_lt, true);

                const key_lt = c.duckdb_map_type_key_type(lt);
                const key_ptr = arena.create(LogicalTypeDesc) catch {
                    var tmp = key_lt;
                    c.duckdb_destroy_logical_type(&tmp);
                    return Error.OutOfMemory;
                };
                key_ptr.* = try fromLogicalType(arena, key_lt, true);

                const val_lt = c.duckdb_map_type_value_type(lt);
                const val_ptr = arena.create(LogicalTypeDesc) catch {
                    var tmp = val_lt;
                    c.duckdb_destroy_logical_type(&tmp);
                    return Error.OutOfMemory;
                };
                val_ptr.* = try fromLogicalType(arena, val_lt, true);

                break :blk .{ .map = .{ .entry_struct = entry_ptr, .key = key_ptr, .value = val_ptr } };
            },
            else => .{ .scalar = id },
        };
    }

    pub fn typeId(self: LogicalTypeDesc) TypeId {
        return switch (self) {
            .scalar => |id| id,
            .decimal => .decimal,
            .@"enum" => .@"enum",
            .list => .list,
            .array => .array,
            .@"struct" => .@"struct",
            .map => .map,
        };
    }
};
