const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const Error = errors.Error;

/// DuckDB DATE: days since 1970-01-01 (`extern struct` layout-identical to `i32` / `duckdb_date`).
pub const Date = extern struct {
    days: i32,

    pub const Ymd = struct {
        year: i32,
        month: u8,
        day: u8,
    };

    /// Construct a `Date` from proleptic Gregorian `(year, month, day)`. Works at both `comptime` and runtime.
    pub fn fromYmd(year: i32, month: u8, day: u8) Error!Date {
        if (month < 1 or month > 12) return Error.InvalidFormat;
        const max_day = daysInMonth(year, month);
        if (day < 1 or day > max_day) return Error.InvalidFormat;

        // Howard Hinnant's civil calendar algorithm (`days_from_civil`).
        const y: i64 = @as(i64, year) - @as(i64, if (month <= 2) 1 else 0);
        const era: i64 = @divFloor(y, 400);
        const yoe: i64 = y - era * 400; // [0, 399]
        const m: i64 = month;
        const doy: i64 = @divTrunc(153 * (m + (if (m > 2) @as(i64, -3) else @as(i64, 9))) + 2, 5) + @as(i64, day) - 1;
        const doe: i64 = yoe * 365 + @divTrunc(yoe, 4) - @divTrunc(yoe, 100) + doy;
        const total_days: i64 = era * 146097 + doe - 719468;
        if (total_days < std.math.minInt(i32) or total_days > std.math.maxInt(i32)) return Error.Overflow;
        return .{ .days = @intCast(total_days) };
    }

    /// Convert days since 1970-01-01 back into proleptic Gregorian `(year, month, day)`. Works at `comptime`.
    pub fn toYmd(self: Date) Ymd {
        const z: i64 = @as(i64, self.days) + 719468;
        const era: i64 = @divFloor(z, 146097);
        const doe: i64 = z - era * 146097; // [0, 146096]
        const yoe: i64 = @divTrunc(doe - @divTrunc(doe, 1460) + @divTrunc(doe, 36524) - @divTrunc(doe, 146096), 365);
        const y: i64 = yoe + era * 400;
        const doy: i64 = doe - (365 * yoe + @divTrunc(yoe, 4) - @divTrunc(yoe, 100));
        const mp: i64 = @divTrunc(5 * doy + 2, 153);
        const d: u8 = @intCast(doy - @divTrunc(153 * mp + 2, 5) + 1);
        const m: u8 = @intCast(mp + (if (mp < 10) @as(i64, 3) else @as(i64, -9)));
        const final_y: i32 = @intCast(y + (if (m <= 2) @as(i64, 1) else @as(i64, 0)));
        return .{ .year = final_y, .month = m, .day = d };
    }

    /// Format a date as `"YYYY-MM-DD"` (or `"-YYYY-MM-DD"` for BCE years) into caller buffer.
    pub fn formatIsoBuf(self: Date, buf: []u8) Error![]const u8 {
        const ymd = self.toYmd();
        if (ymd.year >= 0) {
            const uy: u32 = @intCast(ymd.year);
            return std.mem.print(buf, "{d:0>4}-{d:0>2}-{d:0>2}", .{ uy, ymd.month, ymd.day }) catch Error.BufferTooSmall;
        }
        const abs_y: u32 = @intCast(-@as(i64, ymd.year));
        return std.mem.print(buf, "-{d:0>4}-{d:0>2}-{d:0>2}", .{ abs_y, ymd.month, ymd.day }) catch Error.BufferTooSmall;
    }

    pub fn isLeapYear(year: i32) bool {
        return (@mod(year, 4) == 0) and (@mod(year, 100) != 0 or @mod(year, 400) == 0);
    }

    fn daysInMonth(year: i32, month: u8) u8 {
        return switch (month) {
            1, 3, 5, 7, 8, 10, 12 => 31,
            4, 6, 9, 11 => 30,
            2 => if (isLeapYear(year)) 29 else 28,
            else => 0,
        };
    }
};

/// DuckDB TIME: microseconds since 00:00:00 (`extern struct` layout-identical to `i64` / `duckdb_time`).
pub const Time = extern struct {
    micros: i64,

    pub const Hms = struct {
        hour: u8,
        minute: u8,
        second: u8,
        microsecond: u32 = 0,
    };

    pub fn fromHms(hour: u8, minute: u8, second: u8, microsecond: u32) Error!Time {
        if (hour > 24) return Error.InvalidFormat;
        if (hour == 24 and (minute != 0 or second != 0 or microsecond != 0)) return Error.InvalidFormat;
        if (minute >= 60 or second >= 60 or microsecond >= 1_000_000) return Error.InvalidFormat;
        const total: i64 = (@as(i64, hour) * 3600 + @as(i64, minute) * 60 + @as(i64, second)) * 1_000_000 + @as(i64, microsecond);
        return .{ .micros = total };
    }

    pub fn toHms(self: Time) Hms {
        const clamped: u64 = if (self.micros <= 0) 0 else @intCast(self.micros);
        const us: u32 = @intCast(clamped % 1_000_000);
        const total_secs = clamped / 1_000_000;
        const s: u8 = @intCast(total_secs % 60);
        const total_mins = total_secs / 60;
        const m: u8 = @intCast(total_mins % 60);
        const h: u8 = @intCast(total_mins / 60);
        return .{ .hour = h, .minute = m, .second = s, .microsecond = us };
    }
};

/// DuckDB TIMESTAMP / TIMESTAMP_TZ: microseconds since 1970-01-01 00:00:00 UTC (`extern struct` layout-identical to `i64`).
pub const Timestamp = extern struct {
    micros: i64,

    pub fn fromUnixSeconds(secs: i64) Error!Timestamp {
        return .{ .micros = std.math.mul(i64, secs, 1_000_000) catch return Error.Overflow };
    }

    pub fn fromUnixMillis(ms: i64) Error!Timestamp {
        return .{ .micros = std.math.mul(i64, ms, 1_000) catch return Error.Overflow };
    }

    pub fn fromUnixNanos(ns: i64) Timestamp {
        return .{ .micros = @divTrunc(ns, 1_000) };
    }

    pub fn toUnixSeconds(self: Timestamp) i64 {
        return @divTrunc(self.micros, 1_000_000);
    }

    pub fn toUnixMillis(self: Timestamp) i64 {
        return @divTrunc(self.micros, 1_000);
    }
};

/// DuckDB INTERVAL: months, days, and microseconds (`extern struct` layout-identical to `duckdb_interval`).
pub const Interval = extern struct {
    months: i32,
    days: i32,
    micros: i64,
};

const pow10_f64: [39]f64 = blk: {
    var table: [39]f64 = undefined;
    table[0] = 1.0;
    for (1..39) |i| {
        table[i] = table[i - 1] * 10.0;
    }
    break :blk table;
};

const pow10_u128: [39]u128 = blk: {
    var table: [39]u128 = undefined;
    table[0] = 1;
    for (1..39) |i| {
        table[i] = table[i - 1] * 10;
    }
    break :blk table;
};

/// DuckDB DECIMAL value with width (`1..38`) and scale (`0..38`) metadata.
pub const Decimal = struct {
    width: u8,
    scale: u8,
    /// Unscaled signed integer representation.
    unscaled: i128,

    pub fn toFloat64(self: Decimal) f64 {
        const num: f64 = @floatFromInt(self.unscaled);
        const denom: f64 = if (self.scale < pow10_f64.len)
            pow10_f64[self.scale]
        else
            std.math.pow(f64, 10.0, @floatFromInt(self.scale));
        return num / denom;
    }

    /// Lossless ASCII decimal formatting (e.g. `-12345` at `scale = 2` -> `"-123.45"`).
    /// Avoids IEEE-754 binary floating-point rounding drift for financial values.
    pub fn formatBuf(self: Decimal, buf: []u8) Error![]const u8 {
        if (self.scale >= pow10_u128.len) return Error.InvalidFormat;

        const is_neg = self.unscaled < 0;
        const mag: u128 = if (is_neg)
            @intCast(-%self.unscaled)
        else
            @intCast(self.unscaled);

        var digits_rev: [64]u8 = undefined;
        var dlen: usize = 0;
        var rem = mag;
        if (rem == 0) {
            digits_rev[0] = '0';
            dlen = 1;
        } else {
            while (rem > 0) : (rem /= 10) {
                digits_rev[dlen] = @intCast('0' + (rem % 10));
                dlen += 1;
            }
        }

        const scale_usize: usize = self.scale;
        // Pad leading zeros when magnitude has fewer digits than `scale + 1` (e.g. `0.0005`).
        while (dlen <= scale_usize) : (dlen += 1) {
            digits_rev[dlen] = '0';
        }

        const needed = dlen + (if (is_neg and mag != 0) @as(usize, 1) else 0) + (if (scale_usize > 0) @as(usize, 1) else 0);
        if (buf.len < needed) return Error.BufferTooSmall;

        var pos: usize = 0;
        if (is_neg and mag != 0) {
            buf[pos] = '-';
            pos += 1;
        }

        const int_digits = dlen - scale_usize;
        for (0..int_digits) |i| {
            buf[pos] = digits_rev[dlen - 1 - i];
            pos += 1;
        }
        if (scale_usize > 0) {
            buf[pos] = '.';
            pos += 1;
            for (0..scale_usize) |i| {
                buf[pos] = digits_rev[scale_usize - 1 - i];
                pos += 1;
            }
        }
        return buf[0..pos];
    }
};

/// UUID stored in standard RFC 4122 16-byte big-endian order.
/// DuckDB stores UUIDs internally as `duckdb_hugeint` with the top bit flipped for signed sorting.
pub const Uuid = struct {
    bytes: [16]u8,

    /// Parse a standard 36-char hyphenated UUID (`"550e8400-e29b-41d4-a716-446655440000"`)
    /// or 32-char compact hex UUID (`"550e8400e29b41d4a716446655440000"`). Works at `comptime` and runtime.
    pub fn parse(str: []const u8) Error!Uuid {
        var out: [16]u8 = undefined;
        if (str.len == 36) {
            if (str[8] != '-' or str[13] != '-' or str[18] != '-' or str[23] != '-') {
                return Error.InvalidFormat;
            }
            var src_idx: usize = 0;
            for (&out, 0..) |*slot, byte_idx| {
                if (byte_idx == 4 or byte_idx == 6 or byte_idx == 8 or byte_idx == 10) {
                    src_idx += 1;
                }
                slot.* = try parseHexByte(str[src_idx], str[src_idx + 1]);
                src_idx += 2;
            }
            return .{ .bytes = out };
        }
        if (str.len == 32) {
            for (&out, 0..) |*slot, byte_idx| {
                slot.* = try parseHexByte(str[byte_idx * 2], str[byte_idx * 2 + 1]);
            }
            return .{ .bytes = out };
        }
        return Error.InvalidFormat;
    }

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

fn parseHexNibble(ch: u8) Error!u8 {
    return switch (ch) {
        '0'...'9' => ch - '0',
        'a'...'f' => ch - 'a' + 10,
        'A'...'F' => ch - 'A' + 10,
        else => Error.InvalidFormat,
    };
}

fn parseHexByte(hi: u8, lo: u8) Error!u8 {
    return ((try parseHexNibble(hi)) << 4) | (try parseHexNibble(lo));
}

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

    pub fn toDuckDb(self: TypeId) ?c.duckdb_type {
        return switch (self) {
            .boolean => c.DUCKDB_TYPE_BOOLEAN,
            .tinyint => c.DUCKDB_TYPE_TINYINT,
            .smallint => c.DUCKDB_TYPE_SMALLINT,
            .integer => c.DUCKDB_TYPE_INTEGER,
            .bigint => c.DUCKDB_TYPE_BIGINT,
            .utinyint => c.DUCKDB_TYPE_UTINYINT,
            .usmallint => c.DUCKDB_TYPE_USMALLINT,
            .uinteger => c.DUCKDB_TYPE_UINTEGER,
            .ubigint => c.DUCKDB_TYPE_UBIGINT,
            .float => c.DUCKDB_TYPE_FLOAT,
            .double => c.DUCKDB_TYPE_DOUBLE,
            .timestamp => c.DUCKDB_TYPE_TIMESTAMP,
            .date => c.DUCKDB_TYPE_DATE,
            .time => c.DUCKDB_TYPE_TIME,
            .interval => c.DUCKDB_TYPE_INTERVAL,
            .hugeint => c.DUCKDB_TYPE_HUGEINT,
            .uhugeint => c.DUCKDB_TYPE_UHUGEINT,
            .varchar => c.DUCKDB_TYPE_VARCHAR,
            .blob => c.DUCKDB_TYPE_BLOB,
            .decimal => c.DUCKDB_TYPE_DECIMAL,
            .timestamp_s => c.DUCKDB_TYPE_TIMESTAMP_S,
            .timestamp_ms => c.DUCKDB_TYPE_TIMESTAMP_MS,
            .timestamp_ns => c.DUCKDB_TYPE_TIMESTAMP_NS,
            .uuid => c.DUCKDB_TYPE_UUID,
            .bit => c.DUCKDB_TYPE_BIT,
            .time_tz => c.DUCKDB_TYPE_TIME_TZ,
            .timestamp_tz => c.DUCKDB_TYPE_TIMESTAMP_TZ,
            else => null,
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
