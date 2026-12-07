const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const types = @import("types.zig");
const stmt_mod = @import("stmt.zig");
const result_mod = @import("result.zig");
const vector_mod = @import("vector.zig");
const appender_mod = @import("appender.zig");
const udf_mod = @import("udf.zig");

const Error = errors.Error;
const Diagnostic = errors.Diagnostic;
const ErrorKind = errors.ErrorKind;
const Stmt = stmt_mod.Stmt;
const StreamResult = result_mod.StreamResult;
const VectorView = vector_mod.VectorView;
const StaticColumnBuffer = vector_mod.StaticColumnBuffer;
const ChunkAppender = appender_mod.ChunkAppender;
const QueryAppenderOptions = appender_mod.QueryAppenderOptions;
const ScalarUdfOptions = udf_mod.ScalarUdfOptions;

/// RAII transaction guard over a `Conn`.
///
/// Automatically rolls back in `deinit()` if `commit()` was not reached (for example on early
/// `try` error return), preventing dangling open/aborted transaction states on the connection.
pub const Tx = struct {
    conn: *Conn,
    active: bool = true,

    pub fn commit(self: *Tx) Error!void {
        if (!self.active) return Error.TransactionFailed;
        self.active = false;
        _ = try self.conn.exec("COMMIT", .{});
    }

    pub fn rollback(self: *Tx) Error!void {
        if (!self.active) return;
        self.active = false;
        _ = try self.conn.exec("ROLLBACK", .{});
    }

    pub fn deinit(self: *Tx) void {
        if (self.active) {
            self.active = false;
            _ = self.conn.exec("ROLLBACK", .{}) catch {};
        }
    }
};

/// Lightweight in-process DuckDB connection sharing a parent `DB`.
///
/// Design note:
/// Unlike OLTP drivers (`pg.zig`), DuckDB connections are cheap in-process handles
/// over the same `duckdb_database` catalog and buffer pool. Create one per worker
/// thread instead of funneling threads through a mutex-contended connection pool.
pub const Conn = struct {
    allocator: std.mem.Allocator,
    raw_conn: c.duckdb_connection,

    pub fn open(allocator: std.mem.Allocator, raw_db: c.duckdb_database) Error!Conn {
        var raw_conn: c.duckdb_connection = null;
        if (c.duckdb_connect(raw_db, &raw_conn) == c.DuckDBError) {
            return Error.ConnectFailed;
        }
        return .{
            .allocator = allocator,
            .raw_conn = raw_conn,
        };
    }

    pub fn deinit(self: *Conn) void {
        if (self.raw_conn != null) {
            c.duckdb_disconnect(&self.raw_conn);
            self.raw_conn = null;
        }
    }

    /// Thread-safe query cancellation: interrupts an in-flight query running on this `Conn`
    /// from another thread or timeout watcher.
    pub fn interrupt(self: *const Conn) void {
        if (self.raw_conn != null) {
            c.duckdb_interrupt(self.raw_conn);
        }
    }

    /// Start an MVCC transaction guarded by an RAII `Tx` handle (`defer tx.deinit()` auto-rolls back unless committed).
    pub fn begin(self: *Conn) Error!Tx {
        _ = try self.exec("BEGIN TRANSACTION", .{});
        return .{ .conn = self, .active = true };
    }

    /// Prepare a single SQL statement (multi-statement strings are rejected with `Error.MultiStatementRejected`).
    pub fn prepare(self: *Conn, sql: []const u8) Error!Stmt {
        return Stmt.prepare(self.allocator, self.raw_conn, sql, null);
    }

    pub fn prepareDiag(self: *Conn, sql: []const u8, diag: *?Diagnostic) Error!Stmt {
        return Stmt.prepare(self.allocator, self.raw_conn, sql, diag);
    }

    /// Prepare, bind `params`, and execute `sql` as a streaming `StreamResult`.
    /// Rejects multi-statement SQL strings for injection safety.
    pub fn query(self: *Conn, sql: []const u8, params: anytype) Error!StreamResult {
        return self.queryWithOptions(sql, params, null, null);
    }

    pub fn queryDiag(self: *Conn, sql: []const u8, params: anytype, diag: *?Diagnostic) Error!StreamResult {
        return self.queryWithOptions(sql, params, null, diag);
    }

    pub fn queryWithVectors(
        self: *Conn,
        sql: []const u8,
        params: anytype,
        static_vectors: []VectorView,
    ) Error!StreamResult {
        return self.queryWithOptions(sql, params, static_vectors, null);
    }

    /// Prepare, bind `params`, and stream `sql` with zero Zig heap allocations for flat scalar
    /// schemas (<512-byte SQL) using a caller-owned `StaticVectors(N).buffer()`.
    pub fn queryStatic(
        self: *Conn,
        sql: []const u8,
        params: anytype,
        static_buf: StaticColumnBuffer,
    ) Error!StreamResult {
        var stmt = try Stmt.prepare(self.allocator, self.raw_conn, sql, null);
        errdefer stmt.deinit();
        return stmt.streamEx(params, null, static_buf, null, true);
    }

    pub fn queryWithOptions(
        self: *Conn,
        sql: []const u8,
        params: anytype,
        static_vectors: ?[]VectorView,
        diag: ?*?Diagnostic,
    ) Error!StreamResult {
        var stmt = try Stmt.prepare(self.allocator, self.raw_conn, sql, diag);
        errdefer stmt.deinit();
        return stmt.streamWithOptions(params, static_vectors, diag, true);
    }

    /// Zero-allocation convenience helper: execute `sql`, read column 0 of the first row as `T`,
    /// and return `null` when the result set is empty.
    ///
    /// Rejects borrowed slice types (`[]const u8`) at comptime because the underlying `DataChunk`
    /// is destroyed before returning; use `queryStatic` / `query` for zero-copy string slices.
    pub fn scalar(self: *Conn, comptime T: type, sql: []const u8, params: anytype) Error!?T {
        comptime assertValueOutlivesChunk(T);
        var static_vecs = vector_mod.StaticVectors(4){};
        var res = try self.queryStatic(sql, params, static_vecs.buffer());
        defer res.deinit();

        const first = (try res.nextRow()) orelse return null;
        return try first.get(T, 0);
    }

    /// Zero-allocation convenience helper: execute `sql`, decode the first row into struct/tuple `T`,
    /// and return `null` when the result set is empty.
    ///
    /// Rejects structs containing borrowed slices (`[]const u8`) at comptime to prevent dangling pointers.
    pub fn row(self: *Conn, comptime T: type, sql: []const u8, params: anytype) Error!?T {
        const info = @typeInfo(T);
        if (info != .@"struct") @compileError("Conn.row expects a struct or tuple type");
        comptime assertValueOutlivesChunk(T);

        const cap = comptime @max(8, info.@"struct".field_names.len);
        var static_vecs = vector_mod.StaticVectors(cap){};
        var res = try self.queryStatic(sql, params, static_vecs.buffer());
        defer res.deinit();

        const first = (try res.nextRow()) orelse return null;
        return try first.scan(T);
    }

    /// Prepare, bind `params`, and execute a single non-result statement (`INSERT`, `UPDATE`, `DELETE`, `CREATE`).
    /// Rejects multi-statement SQL strings.
    pub fn exec(self: *Conn, sql: []const u8, params: anytype) Error!u64 {
        return self.execDiag(sql, params, null);
    }

    pub fn execDiag(self: *Conn, sql: []const u8, params: anytype, diag: ?*?Diagnostic) Error!u64 {
        var stmt = try Stmt.prepare(self.allocator, self.raw_conn, sql, diag);
        defer stmt.deinit();
        return stmt.execDiag(params, diag);
    }

    /// Explicitly execute a multi-statement SQL DDL/migration script (no parameter binding).
    /// Separated from `exec` / `query` so single-statement calls remain immune to stacked-query injection.
    pub fn execScript(self: *Conn, script_sql: []const u8) Error!void {
        return self.execScriptDiag(script_sql, null);
    }

    pub fn execScriptDiag(self: *Conn, script_sql: []const u8, diag: ?*?Diagnostic) Error!void {
        var sql_z = try errors.StackZ.init(self.allocator, script_sql);
        defer sql_z.deinit(self.allocator);

        var raw_res: c.duckdb_result = undefined;
        defer c.duckdb_destroy_result(&raw_res);

        if (c.duckdb_query(self.raw_conn, sql_z.rebind().ptr, &raw_res) == c.DuckDBError) {
            const kind = ErrorKind.fromDuckDb(c.duckdb_result_error_type(&raw_res));
            errors.setDiagnostic(self.allocator, diag, kind, c.duckdb_result_error(&raw_res));
            return Error.ExecuteFailed;
        }
    }

    /// Open a vectorized `ChunkAppender` (2048-row `duckdb_data_chunk` batches) for `table`.
    pub fn appender(self: *Conn, schema: ?[]const u8, table: []const u8) Error!ChunkAppender {
        return ChunkAppender.init(self.allocator, self.raw_conn, schema, table, null);
    }

    pub fn appenderDiag(
        self: *Conn,
        schema: ?[]const u8,
        table: []const u8,
        diag: *?Diagnostic,
    ) Error!ChunkAppender {
        return ChunkAppender.init(self.allocator, self.raw_conn, schema, table, diag);
    }

    /// Open a vectorized `ChunkAppender` targeting a 3-part `catalog.schema.table`
    /// (for example attached Iceberg / S3 Tables / PostgreSQL / DuckDB catalogs).
    pub fn appenderCatalog(
        self: *Conn,
        catalog: ?[]const u8,
        schema: ?[]const u8,
        table: []const u8,
    ) Error!ChunkAppender {
        return ChunkAppender.initCatalog(self.allocator, self.raw_conn, catalog, schema, table, null);
    }

    /// Open a DuckDB 2.0 query-backed `ChunkAppender` (`duckdb_appender_create_query`) that streams
    /// 2048-row `DataChunk`s into `INSERT ... ON CONFLICT DO UPDATE`, `MERGE INTO`, `UPDATE`, or `DELETE`.
    pub fn queryAppender(
        self: *Conn,
        query_sql: []const u8,
        column_types: []const types.TypeId,
        opts: QueryAppenderOptions,
    ) Error!ChunkAppender {
        return ChunkAppender.initQuery(self.allocator, self.raw_conn, query_sql, column_types, opts, null);
    }

    pub fn queryAppenderDiag(
        self: *Conn,
        query_sql: []const u8,
        column_types: []const types.TypeId,
        opts: QueryAppenderOptions,
        diag: *?Diagnostic,
    ) Error!ChunkAppender {
        return ChunkAppender.initQuery(self.allocator, self.raw_conn, query_sql, column_types, opts, diag);
    }

    /// Register a comptime-typed Zig function as a vectorized DuckDB 2.0 scalar UDF on this connection.
    pub fn registerScalarFn(self: *Conn, name: []const u8, comptime func: anytype) Error!void {
        return udf_mod.registerScalarFn(self.allocator, self.raw_conn, name, func, .{});
    }

    pub fn registerScalarFnWithOptions(
        self: *Conn,
        name: []const u8,
        comptime func: anytype,
        opts: ScalarUdfOptions,
    ) Error!void {
        return udf_mod.registerScalarFn(self.allocator, self.raw_conn, name, func, opts);
    }
};

fn assertValueOutlivesChunk(comptime T: type) void {
    switch (@typeInfo(T)) {
        .pointer => @compileError(
            "Conn.scalar / Conn.row destroys the underlying DataChunk before returning; " ++
                "borrowed pointer/slice type `" ++ @typeName(T) ++ "` would dangle. Use Conn.queryStatic or Conn.query instead.",
        ),
        .optional => |opt| assertValueOutlivesChunk(opt.child),
        .@"struct" => |st| {
            if (T == vector_mod.ListSlice or T == vector_mod.ArraySlice or T == vector_mod.StructValue or T == vector_mod.MapSlice) {
                @compileError("Conn.scalar / Conn.row cannot return borrowed nested view `" ++ @typeName(T) ++ "`");
            }
            for (st.field_types) |ft| {
                assertValueOutlivesChunk(ft);
            }
        },
        else => {},
    }
}
