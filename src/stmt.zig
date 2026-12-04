const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const types = @import("types.zig");
const result_mod = @import("result.zig");
const vector_mod = @import("vector.zig");
const appender_mod = @import("appender.zig");

const Error = errors.Error;
const Diagnostic = errors.Diagnostic;
const ErrorKind = errors.ErrorKind;
const StreamResult = result_mod.StreamResult;
const VectorView = vector_mod.VectorView;
const StaticColumnBuffer = vector_mod.StaticColumnBuffer;
const Blob = appender_mod.Blob;

/// Prepared single-statement handle backed by `duckdb_prepared_statement`.
///
/// Security contract:
/// `Stmt.prepare` uses `duckdb_extract_statements` + `duckdb_prepare_extracted_statement`
/// and rejects any SQL string containing multiple statements (`SELECT 1; DROP TABLE ...`)
/// with `Error.MultiStatementRejected`. For intentional multi-statement DDL scripts, use
/// `Conn.execScript` explicitly.
pub const Stmt = struct {
    allocator: std.mem.Allocator,
    raw_stmt: c.duckdb_prepared_statement,

    pub fn prepare(
        allocator: std.mem.Allocator,
        raw_conn: c.duckdb_connection,
        sql: []const u8,
        diag: ?*?Diagnostic,
    ) Error!Stmt {
        var sql_z = try errors.StackZ.init(allocator, sql);
        defer sql_z.deinit(allocator);

        var extracted: c.duckdb_extracted_statements = null;
        defer if (extracted != null) c.duckdb_destroy_extracted(&extracted);

        const count = c.duckdb_extract_statements(raw_conn, sql_z.rebind().ptr, &extracted);
        if (count == 0) {
            const msg = if (extracted != null) c.duckdb_extract_statements_error(extracted) else null;
            errors.setDiagnostic(allocator, diag, .parser, msg);
            return Error.PrepareFailed;
        }
        if (count > 1) {
            errors.setDiagnostic(
                allocator,
                diag,
                .invalid_input,
                "multiple SQL statements rejected in Stmt.prepare; use Conn.execScript for DDL scripts",
            );
            return Error.MultiStatementRejected;
        }

        var raw_stmt: c.duckdb_prepared_statement = null;
        if (c.duckdb_prepare_extracted_statement(raw_conn, extracted, 0, &raw_stmt) == c.DuckDBError) {
            const msg = if (raw_stmt != null) c.duckdb_prepare_error(raw_stmt) else null;
            errors.setDiagnostic(allocator, diag, .binder, msg);
            if (raw_stmt != null) c.duckdb_destroy_prepare(&raw_stmt);
            return Error.PrepareFailed;
        }

        return .{
            .allocator = allocator,
            .raw_stmt = raw_stmt,
        };
    }

    pub fn deinit(self: *Stmt) void {
        if (self.raw_stmt != null) {
            c.duckdb_destroy_prepare(&self.raw_stmt);
            self.raw_stmt = null;
        }
    }

    pub fn paramCount(self: *const Stmt) usize {
        return @intCast(c.duckdb_nparams(self.raw_stmt));
    }

    pub fn clearBindings(self: *Stmt) Error!void {
        if (c.duckdb_clear_bindings(self.raw_stmt) == c.DuckDBError) {
            return Error.BindFailed;
        }
    }

    /// Bind a tuple/struct of positional parameters (1-indexed in DuckDB).
    pub fn bindAll(self: *Stmt, params: anytype) Error!void {
        const P = @TypeOf(params);
        const info = @typeInfo(P);
        if (info != .@"struct") @compileError("Stmt.bindAll expects a tuple or struct of parameters");

        inline for (info.@"struct".field_names, 0..) |fname, idx| {
            try self.bind(idx + 1, @field(params, fname));
        }
    }

    /// Bind a single 1-indexed positional parameter.
    pub fn bind(self: *Stmt, param_idx: usize, value: anytype) Error!void {
        const V = @TypeOf(value);
        if (V == @TypeOf(null)) {
            if (c.duckdb_bind_null(self.raw_stmt, param_idx) == c.DuckDBError) return Error.BindFailed;
            return;
        }
        if (@typeInfo(V) == .optional) {
            if (value) |unwrapped| {
                return self.bind(param_idx, unwrapped);
            } else {
                if (c.duckdb_bind_null(self.raw_stmt, param_idx) == c.DuckDBError) return Error.BindFailed;
                return;
            }
        }

        const rc: c.duckdb_state = switch (V) {
            bool => c.duckdb_bind_boolean(self.raw_stmt, param_idx, value),
            i8 => c.duckdb_bind_int8(self.raw_stmt, param_idx, value),
            i16 => c.duckdb_bind_int16(self.raw_stmt, param_idx, value),
            i32 => c.duckdb_bind_int32(self.raw_stmt, param_idx, value),
            i64 => c.duckdb_bind_int64(self.raw_stmt, param_idx, value),
            comptime_int => blk: {
                if (value >= std.math.minInt(i64) and value <= std.math.maxInt(i64)) {
                    break :blk c.duckdb_bind_int64(self.raw_stmt, param_idx, @intCast(value));
                }
                break :blk c.duckdb_bind_hugeint(self.raw_stmt, param_idx, types.i128ToHugeint(value));
            },
            u8 => c.duckdb_bind_uint8(self.raw_stmt, param_idx, value),
            u16 => c.duckdb_bind_uint16(self.raw_stmt, param_idx, value),
            u32 => c.duckdb_bind_uint32(self.raw_stmt, param_idx, value),
            u64 => c.duckdb_bind_uint64(self.raw_stmt, param_idx, value),
            i128 => c.duckdb_bind_hugeint(self.raw_stmt, param_idx, types.i128ToHugeint(value)),
            u128 => c.duckdb_bind_uhugeint(self.raw_stmt, param_idx, types.u128ToUhugeint(value)),
            f32 => c.duckdb_bind_float(self.raw_stmt, param_idx, value),
            f64, comptime_float => c.duckdb_bind_double(self.raw_stmt, param_idx, @floatCast(value)),
            types.Date => c.duckdb_bind_date(self.raw_stmt, param_idx, .{ .days = value.days }),
            types.Time => c.duckdb_bind_time(self.raw_stmt, param_idx, .{ .micros = value.micros }),
            types.Timestamp => c.duckdb_bind_timestamp(self.raw_stmt, param_idx, .{ .micros = value.micros }),
            types.Interval => c.duckdb_bind_interval(self.raw_stmt, param_idx, .{
                .months = value.months,
                .days = value.days,
                .micros = value.micros,
            }),
            types.Decimal => c.duckdb_bind_decimal(self.raw_stmt, param_idx, .{
                .width = value.width,
                .scale = value.scale,
                .value = types.i128ToHugeint(value.unscaled),
            }),
            types.Uuid => blk: {
                const val = c.duckdb_create_uuid(value.toUhugeint());
                if (val == null) return Error.BindFailed;
                var mut_val = val;
                defer c.duckdb_destroy_value(&mut_val);
                break :blk c.duckdb_bind_value(self.raw_stmt, param_idx, val);
            },
            Blob => blk: {
                const ptr: ?*const anyopaque = if (value.bytes.len > 0) value.bytes.ptr else "";
                break :blk c.duckdb_bind_blob(self.raw_stmt, param_idx, ptr, value.bytes.len);
            },
            else => blk: {
                if (comptime isStringSlice(V)) {
                    const s: []const u8 = value;
                    const ptr: [*c]const u8 = if (s.len > 0) s.ptr else "";
                    const val = c.duckdb_create_varchar_length(ptr, s.len);
                    if (val == null) return Error.BindFailed;
                    var mut_val = val;
                    defer c.duckdb_destroy_value(&mut_val);
                    break :blk c.duckdb_bind_value(self.raw_stmt, param_idx, val);
                }
                @compileError("Unsupported parameter type for Stmt.bind: " ++ @typeName(V));
            },
        };

        if (rc == c.DuckDBError) return Error.BindFailed;
    }

    /// Execute a prepared statement using DuckDB 2.0's non-deprecated streaming pipeline
    /// (`duckdb_pending_prepared` -> `duckdb_execute_pending` -> `StreamResult`).
    pub fn stream(self: *Stmt, params: anytype) Error!StreamResult {
        return self.streamWithOptions(params, null, null, false);
    }

    /// Execute a prepared statement with zero Zig heap allocations for flat scalar schemas
    /// using a caller-owned `StaticVectors(N).buffer()`.
    pub fn streamStatic(
        self: *Stmt,
        params: anytype,
        static_buf: StaticColumnBuffer,
    ) Error!StreamResult {
        return self.streamEx(params, null, static_buf, null, false);
    }

    pub fn streamWithOptions(
        self: *Stmt,
        params: anytype,
        static_vectors: ?[]VectorView,
        diag: ?*?Diagnostic,
        take_stmt_ownership: bool,
    ) Error!StreamResult {
        return self.streamEx(params, static_vectors, null, diag, take_stmt_ownership);
    }

    pub fn streamEx(
        self: *Stmt,
        params: anytype,
        static_vectors: ?[]VectorView,
        static_buf: ?StaticColumnBuffer,
        diag: ?*?Diagnostic,
        take_stmt_ownership: bool,
    ) Error!StreamResult {
        try self.bindAll(params);

        var raw_res: c.duckdb_result = undefined;
        if (c.duckdb_execute_prepared(self.raw_stmt, &raw_res) == c.DuckDBError) {
            const kind = ErrorKind.fromDuckDb(c.duckdb_result_error_type(&raw_res));
            errors.setDiagnostic(self.allocator, diag, kind, c.duckdb_result_error(&raw_res));
            c.duckdb_destroy_result(&raw_res);
            return Error.ExecuteFailed;
        }

        const owned: ?c.duckdb_prepared_statement = if (take_stmt_ownership) blk: {
            const s = self.raw_stmt;
            self.raw_stmt = null;
            break :blk s;
        } else null;

        if (static_buf) |sb| {
            return StreamResult.initWithBuffer(self.allocator, raw_res, owned, sb);
        }
        return StreamResult.init(self.allocator, raw_res, owned, static_vectors);
    }

    /// Execute a non-result statement (`INSERT`, `UPDATE`, `DELETE`, `CREATE`) and return rows changed.
    pub fn exec(self: *Stmt, params: anytype) Error!u64 {
        return self.execDiag(params, null);
    }

    pub fn execDiag(self: *Stmt, params: anytype, diag: ?*?Diagnostic) Error!u64 {
        try self.bindAll(params);

        var raw_res: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&raw_res);

        if (c.duckdb_execute_prepared(self.raw_stmt, &raw_res) == c.DuckDBError) {
            const kind = ErrorKind.fromDuckDb(c.duckdb_result_error_type(&raw_res));
            errors.setDiagnostic(self.allocator, diag, kind, c.duckdb_result_error(&raw_res));
            return Error.ExecuteFailed;
        }

        return c.duckdb_rows_changed(&raw_res);
    }
};

fn isStringSlice(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .pointer => |p| switch (p.size) {
            .slice => p.child == u8,
            .one => switch (@typeInfo(p.child)) {
                .array => |arr| arr.child == u8,
                else => false,
            },
            else => false,
        },
        else => false,
    };
}
