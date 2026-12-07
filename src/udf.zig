const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const types = @import("types.zig");

const Error = errors.Error;

pub const ScalarUdfOptions = struct {
    /// Mark function as `VOLATILE` (re-evaluated per row, e.g. random/clock functions).
    volatile_fn: bool = false,
};

/// Register a Zig function `func` on `raw_conn` as a vectorized DuckDB 2.0 scalar UDF.
///
/// Supported parameter & return types (plus `?T` optionals and `!T` error unions on return):
/// `bool`, `i8`, `i16`, `i32`, `i64`, `i128`, `u8`, `u16`, `u32`, `u64`, `u128`,
/// `f32`, `f64`, `Date`, `Time`, `Timestamp`, `Interval`, `Uuid`, and `[]const u8`.
///
/// - Standard SQL `NULL` propagation: when all parameters are non-optional Zig types, any `NULL`
///   input row automatically produces `NULL` output without invoking `func`.
/// - Custom `NULL` handling: if any parameter in `func` is `?T`, `duckdb_scalar_function_set_special_handling`
///   is enabled automatically and `func` receives `null` for SQL `NULL` cells.
/// - Error handling: if `func` returns an error union (`!R`) and yields an error on any row,
///   `duckdb_scalar_function_set_error` surfaces `@errorName(err)` cleanly to the SQL caller.
pub fn registerScalarFn(
    allocator: std.mem.Allocator,
    raw_conn: c.duckdb_connection,
    name: []const u8,
    comptime func: anytype,
    opts: ScalarUdfOptions,
) Error!void {
    if (name.len == 0) return Error.IdentifierInvalid;
    var name_z = try errors.StackZ.init(allocator, name);
    defer name_z.deinit(allocator);

    const FnInfo = switch (@typeInfo(@TypeOf(func))) {
        .@"fn" => |f| f,
        else => @compileError("registerScalarFn expects a Zig function, got " ++ @typeName(@TypeOf(func))),
    };
    if (FnInfo.attrs.varargs or FnInfo.is_generic) {
        @compileError("registerScalarFn requires a concrete non-varargs Zig function");
    }

    const raw_ret = FnInfo.return_type orelse @compileError("UDF must have a concrete return type");
    const UnwrappedRet = unwrapErrorUnionPayload(raw_ret);
    const RetBase = unwrapOptionalPayload(UnwrappedRet);

    const has_optional_param = comptime blk: {
        for (FnInfo.param_types) |maybe_pt| {
            const pt = maybe_pt orelse @compileError("UDF parameters must have concrete types");
            if (@typeInfo(pt) == .optional) break :blk true;
        }
        break :blk false;
    };

    var sf = c.duckdb_create_scalar_function();
    if (sf == null) return Error.FunctionRegistrationFailed;
    defer c.duckdb_destroy_scalar_function(&sf);

    c.duckdb_scalar_function_set_name(sf, name_z.rebind().ptr);
    if (opts.volatile_fn) {
        c.duckdb_scalar_function_set_volatile(sf);
    }
    if (has_optional_param or @typeInfo(UnwrappedRet) == .optional) {
        c.duckdb_scalar_function_set_special_handling(sf);
    }

    inline for (FnInfo.param_types) |maybe_pt| {
        const ParamBase = unwrapOptionalPayload(maybe_pt.?);
        var lt = c.duckdb_create_logical_type(comptime duckTypeForZig(ParamBase));
        if (lt == null) return Error.FunctionRegistrationFailed;
        defer c.duckdb_destroy_logical_type(&lt);
        c.duckdb_scalar_function_add_parameter(sf, lt);
    }

    {
        var ret_lt = c.duckdb_create_logical_type(comptime duckTypeForZig(RetBase));
        if (ret_lt == null) return Error.FunctionRegistrationFailed;
        defer c.duckdb_destroy_logical_type(&ret_lt);
        c.duckdb_scalar_function_set_return_type(sf, ret_lt);
    }

    const Adapter = struct {
        fn callback(
            info: c.duckdb_function_info,
            input: c.duckdb_data_chunk,
            output: c.duckdb_vector,
        ) callconv(.c) void {
            const row_count: usize = @intCast(c.duckdb_data_chunk_get_size(input));
            if (row_count == 0) return;

            var in_vecs: [FnInfo.param_types.len]c.duckdb_vector = undefined;
            var in_ptrs: [FnInfo.param_types.len]?*anyopaque = undefined;
            var in_masks: [FnInfo.param_types.len]?[*]const u64 = undefined;

            inline for (0..FnInfo.param_types.len) |pi| {
                in_vecs[pi] = c.duckdb_data_chunk_get_vector(input, pi);
                in_ptrs[pi] = c.duckdb_vector_get_data(in_vecs[pi]);
                const m = c.duckdb_vector_get_validity(in_vecs[pi]);
                in_masks[pi] = if (m != null) @ptrCast(m) else null;
            }

            const out_ptr = c.duckdb_vector_get_data(output);
            var out_mask: ?[*]u64 = null;

            for (0..row_count) |row| {
                if (!has_optional_param) {
                    var any_null = false;
                    inline for (0..FnInfo.param_types.len) |pi| {
                        if (!rowIsValid(in_masks[pi], row)) any_null = true;
                    }
                    if (any_null) {
                        setOutputNull(output, &out_mask, row);
                        continue;
                    }
                }

                var args: std.meta.ArgsTuple(@TypeOf(func)) = undefined;
                inline for (FnInfo.param_types, 0..) |maybe_pt, pi| {
                    const PType = maybe_pt.?;
                    if (@typeInfo(PType) == .optional) {
                        const Child = @typeInfo(PType).optional.child;
                        args[pi] = if (rowIsValid(in_masks[pi], row))
                            readUdfInput(Child, in_ptrs[pi].?, row)
                        else
                            null;
                    } else {
                        args[pi] = readUdfInput(PType, in_ptrs[pi].?, row);
                    }
                }

                const raw_out = @call(.auto, func, args);
                const unwrapped_out: UnwrappedRet = if (@typeInfo(raw_ret) == .error_union) blk: {
                    break :blk raw_out catch |err| {
                        c.duckdb_scalar_function_set_error(info, @errorName(err).ptr);
                        return;
                    };
                } else raw_out;

                if (@typeInfo(UnwrappedRet) == .optional) {
                    if (unwrapped_out) |val| {
                        writeUdfOutput(RetBase, output, out_ptr.?, row, val);
                    } else {
                        setOutputNull(output, &out_mask, row);
                    }
                } else {
                    writeUdfOutput(RetBase, output, out_ptr.?, row, unwrapped_out);
                }
            }
        }
    };

    c.duckdb_scalar_function_set_function(sf, Adapter.callback);
    if (c.duckdb_register_scalar_function(raw_conn, sf) == c.DuckDBError) {
        return Error.FunctionRegistrationFailed;
    }
}

inline fn rowIsValid(mask_opt: ?[*]const u64, row: usize) bool {
    const mask = mask_opt orelse return true;
    const word = mask[row >> 6];
    const bit: u6 = @truncate(row & 63);
    return (word & (@as(u64, 1) << bit)) != 0;
}

inline fn setOutputNull(output: c.duckdb_vector, out_mask: *?[*]u64, row: usize) void {
    if (out_mask.* == null) {
        c.duckdb_vector_ensure_validity_writable(output);
        out_mask.* = c.duckdb_vector_get_validity(output);
    }
    const mask = out_mask.*.?;
    const word = &mask[row >> 6];
    const bit: u6 = @truncate(row & 63);
    word.* &= ~(@as(u64, 1) << bit);
}

fn unwrapErrorUnionPayload(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .error_union => |eu| eu.payload,
        else => T,
    };
}

fn unwrapOptionalPayload(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .optional => |opt| opt.child,
        else => T,
    };
}

fn duckTypeForZig(comptime T: type) c.duckdb_type {
    return switch (T) {
        bool => c.DUCKDB_TYPE_BOOLEAN,
        i8 => c.DUCKDB_TYPE_TINYINT,
        i16 => c.DUCKDB_TYPE_SMALLINT,
        i32 => c.DUCKDB_TYPE_INTEGER,
        i64 => c.DUCKDB_TYPE_BIGINT,
        i128 => c.DUCKDB_TYPE_HUGEINT,
        u8 => c.DUCKDB_TYPE_UTINYINT,
        u16 => c.DUCKDB_TYPE_USMALLINT,
        u32 => c.DUCKDB_TYPE_UINTEGER,
        u64 => c.DUCKDB_TYPE_UBIGINT,
        u128 => c.DUCKDB_TYPE_UHUGEINT,
        f32 => c.DUCKDB_TYPE_FLOAT,
        f64 => c.DUCKDB_TYPE_DOUBLE,
        types.Date => c.DUCKDB_TYPE_DATE,
        types.Time => c.DUCKDB_TYPE_TIME,
        types.Timestamp => c.DUCKDB_TYPE_TIMESTAMP,
        types.Interval => c.DUCKDB_TYPE_INTERVAL,
        types.Uuid => c.DUCKDB_TYPE_UUID,
        []const u8 => c.DUCKDB_TYPE_VARCHAR,
        else => @compileError("Unsupported scalar UDF type: " ++ @typeName(T)),
    };
}

inline fn readUdfInput(comptime T: type, raw_ptr: *anyopaque, row: usize) T {
    return switch (T) {
        bool,
        i8,
        i16,
        i32,
        i64,
        u8,
        u16,
        u32,
        u64,
        f32,
        f64,
        types.Date,
        types.Time,
        types.Timestamp,
        types.Interval,
        => blk: {
            const p: [*]const T = @ptrCast(@alignCast(raw_ptr));
            break :blk p[row];
        },
        i128 => blk: {
            const p: [*]const c.duckdb_hugeint = @ptrCast(@alignCast(raw_ptr));
            break :blk types.hugeintToI128(p[row]);
        },
        u128 => blk: {
            const p: [*]const c.duckdb_uhugeint = @ptrCast(@alignCast(raw_ptr));
            break :blk types.uhugeintToU128(p[row]);
        },
        types.Uuid => blk: {
            const p: [*]const c.duckdb_hugeint = @ptrCast(@alignCast(raw_ptr));
            break :blk types.Uuid.fromHugeint(p[row]);
        },
        []const u8 => blk: {
            const p: [*]const c.duckdb_string_t = @ptrCast(@alignCast(raw_ptr));
            break :blk types.sliceDuckString(&p[row]);
        },
        else => unreachable,
    };
}

inline fn writeUdfOutput(
    comptime T: type,
    vec: c.duckdb_vector,
    raw_ptr: *anyopaque,
    row: usize,
    val: T,
) void {
    switch (T) {
        bool,
        i8,
        i16,
        i32,
        i64,
        u8,
        u16,
        u32,
        u64,
        f32,
        f64,
        types.Date,
        types.Time,
        types.Timestamp,
        types.Interval,
        => {
            const p: [*]T = @ptrCast(@alignCast(raw_ptr));
            p[row] = val;
        },
        i128 => {
            const p: [*]c.duckdb_hugeint = @ptrCast(@alignCast(raw_ptr));
            p[row] = types.i128ToHugeint(val);
        },
        u128 => {
            const p: [*]c.duckdb_uhugeint = @ptrCast(@alignCast(raw_ptr));
            p[row] = types.u128ToUhugeint(val);
        },
        types.Uuid => {
            const p: [*]c.duckdb_hugeint = @ptrCast(@alignCast(raw_ptr));
            p[row] = val.toHugeint();
        },
        []const u8 => {
            const ptr: [*c]const u8 = if (val.len > 0) val.ptr else "";
            c.duckdb_vector_assign_string_element_len(vec, row, ptr, val.len);
        },
        else => unreachable,
    }
}
