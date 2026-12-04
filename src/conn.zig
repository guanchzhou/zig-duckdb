const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const stmt_mod = @import("stmt.zig");
const result_mod = @import("result.zig");
const vector_mod = @import("vector.zig");
const appender_mod = @import("appender.zig");

const Error = errors.Error;
const Diagnostic = errors.Diagnostic;
const ErrorKind = errors.ErrorKind;
const Stmt = stmt_mod.Stmt;
const StreamResult = result_mod.StreamResult;
const VectorView = vector_mod.VectorView;
const StaticColumnBuffer = vector_mod.StaticColumnBuffer;
const ChunkAppender = appender_mod.ChunkAppender;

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
};
