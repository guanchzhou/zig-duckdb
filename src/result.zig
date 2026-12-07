const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const types = @import("types.zig");
const vector_mod = @import("vector.zig");

const Error = errors.Error;
const Diagnostic = errors.Diagnostic;
const ErrorKind = errors.ErrorKind;
const LogicalTypeDesc = types.LogicalTypeDesc;
const VectorView = vector_mod.VectorView;
const StaticColumnBuffer = vector_mod.StaticColumnBuffer;

/// View over one materialized 2048-row `duckdb_data_chunk` returned by `StreamResult.nextChunk()`.
/// Slices inside `ChunkView` remain valid until the next `nextChunk()` or `StreamResult.deinit()`.
pub const ChunkView = struct {
    row_count: usize,
    columns: []const VectorView,
    column_names: []const []const u8,

    pub fn columnCount(self: ChunkView) usize {
        return self.columns.len;
    }

    pub fn column(self: ChunkView, col_idx: usize) Error!*const VectorView {
        if (col_idx >= self.columns.len) return Error.ColumnOutOfBounds;
        return &self.columns[col_idx];
    }

    pub fn columnByName(self: ChunkView, name: []const u8) ?*const VectorView {
        for (self.column_names, 0..) |cname, idx| {
            if (std.ascii.eqlIgnoreCase(cname, name)) return &self.columns[idx];
        }
        return null;
    }

    pub fn slice(self: ChunkView, comptime T: type, col_idx: usize) Error![]const T {
        const col = try self.column(col_idx);
        return col.slice(T);
    }

    /// Obtain a zero-copy `StringColumnView` over a `VARCHAR` or `BLOB` column.
    pub fn strings(self: ChunkView, col_idx: usize) Error!vector_mod.StringColumnView {
        const col = try self.column(col_idx);
        return col.strings();
    }

    pub fn get(self: ChunkView, comptime T: type, col_idx: usize, row_idx: usize) Error!T {
        const col = try self.column(col_idx);
        return col.get(T, row_idx);
    }

    pub fn row(self: ChunkView, row_idx: usize) Error!RowView {
        if (row_idx >= self.row_count) return Error.RowOutOfBounds;
        return .{
            .columns = self.columns,
            .column_names = self.column_names,
            .row_idx = row_idx,
        };
    }
};

/// Lightweight zero-allocation cursor over a single row inside a `ChunkView`.
pub const RowView = struct {
    columns: []const VectorView,
    column_names: []const []const u8,
    row_idx: usize,

    pub fn get(self: RowView, comptime T: type, col_idx: usize) Error!T {
        if (col_idx >= self.columns.len) return Error.ColumnOutOfBounds;
        return self.columns[col_idx].get(T, self.row_idx);
    }

    pub fn isNull(self: RowView, col_idx: usize) bool {
        if (col_idx >= self.columns.len) return true;
        return self.columns[col_idx].isNull(self.row_idx);
    }

    /// Decode a row directly into a Zig struct by matching struct field names
    /// (or positional order when `T` is a tuple) at comptime.
    /// Zero heap allocation unless caller explicitly duplicates returned slices.
    pub fn scan(self: RowView, comptime T: type) Error!T {
        const info = @typeInfo(T);
        if (info != .@"struct") @compileError("RowView.scan expects a struct or tuple type");

        var out: T = undefined;
        const st = info.@"struct";
        if (st.is_tuple) {
            inline for (st.field_names, st.field_types, 0..) |fname, FType, idx| {
                @field(out, fname) = try self.get(FType, idx);
            }
            return out;
        }

        inline for (st.field_names, st.field_types, 0..) |fname, FType, field_pos| {
            const col_idx = if (field_pos < self.column_names.len and std.ascii.eqlIgnoreCase(self.column_names[field_pos], fname))
                field_pos
            else
                (self.indexOfColumn(fname) orelse return Error.ColumnOutOfBounds);
            @field(out, fname) = try self.get(FType, col_idx);
        }
        return out;
    }

    pub fn indexOfColumn(self: RowView, name: []const u8) ?usize {
        for (self.column_names, 0..) |cname, idx| {
            if (std.ascii.eqlIgnoreCase(cname, name)) return idx;
        }
        return null;
    }
};

/// Pre-resolved struct cursor over `StreamResult`: maps Zig struct field names to DuckDB
/// column indices once upfront, eliminating per-row column name lookups across millions of rows.
pub fn StructScanner(comptime T: type) type {
    const info = @typeInfo(T);
    if (info != .@"struct") @compileError("StructScanner expects a struct or tuple type");
    const st = info.@"struct";

    return struct {
        stream: *StreamResult,
        col_indices: [st.field_names.len]usize,

        pub fn next(self: *@This()) Error!?T {
            if (self.stream.active_chunk == null or self.stream.current_row >= self.stream.current_chunk_rows) {
                const maybe_chunk = try self.stream.nextChunk();
                if (maybe_chunk == null) return null;
            }
            const row_idx = self.stream.current_row;
            self.stream.current_row += 1;

            var out: T = undefined;
            inline for (st.field_names, st.field_types, 0..) |fname, FType, fi| {
                @field(out, fname) = try self.stream.vectors[self.col_indices[fi]].get(FType, row_idx);
            }
            return out;
        }
    };
}

/// Streaming DuckDB 2.0 result driven by `duckdb_fetch_chunk`.
///
/// Guarantees deterministic RAII cleanup:
/// - Active `duckdb_data_chunk` is ALWAYS destroyed on `deinit()` even on early loop break!
/// - Owned `duckdb_prepared_statement` (when created via `Conn.query`) is destroyed on `deinit()`.
/// - All column `duckdb_logical_type` handles are destroyed immediately during `init` after
///   cloning metadata into `arena`.
pub const StreamResult = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    raw_result: c.duckdb_result,
    owned_stmt: ?c.duckdb_prepared_statement = null,
    active_chunk: c.duckdb_data_chunk = null,

    column_descs: []LogicalTypeDesc,
    column_names: [][]const u8,
    vectors: []VectorView,

    current_row: usize = 0,
    current_chunk_rows: usize = 0,
    exhausted: bool = false,

    pub fn init(
        allocator: std.mem.Allocator,
        raw_result: c.duckdb_result,
        owned_stmt: ?c.duckdb_prepared_statement,
        static_vectors: ?[]VectorView,
    ) Error!StreamResult {
        return initEx(allocator, raw_result, owned_stmt, static_vectors, null);
    }

    pub fn initWithBuffer(
        allocator: std.mem.Allocator,
        raw_result: c.duckdb_result,
        owned_stmt: ?c.duckdb_prepared_statement,
        static_buf: StaticColumnBuffer,
    ) Error!StreamResult {
        return initEx(allocator, raw_result, owned_stmt, null, static_buf);
    }

    fn initEx(
        allocator: std.mem.Allocator,
        raw_result: c.duckdb_result,
        owned_stmt: ?c.duckdb_prepared_statement,
        static_vectors: ?[]VectorView,
        static_buf: ?StaticColumnBuffer,
    ) Error!StreamResult {
        var res_copy = raw_result;
        var stmt_copy = owned_stmt;

        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer {
            arena.deinit();
            c.duckdb_destroy_result(&res_copy);
            if (stmt_copy) |*s| c.duckdb_destroy_prepare(s);
        }

        const aa = arena.allocator();
        const col_count: usize = @intCast(c.duckdb_column_count(&res_copy));

        const descs: []LogicalTypeDesc = if (static_buf) |sb|
            if (sb.descs.len >= col_count) sb.descs[0..col_count] else (aa.alloc(LogicalTypeDesc, col_count) catch return Error.OutOfMemory)
        else
            aa.alloc(LogicalTypeDesc, col_count) catch return Error.OutOfMemory;

        const names: [][]const u8 = if (static_buf) |sb|
            if (sb.names.len >= col_count) sb.names[0..col_count] else (aa.alloc([]const u8, col_count) catch return Error.OutOfMemory)
        else
            aa.alloc([]const u8, col_count) catch return Error.OutOfMemory;

        for (0..col_count) |idx| {
            const cname = c.duckdb_column_name(&res_copy, idx);
            names[idx] = if (cname != null) std.mem.span(cname) else "";
            const lt = c.duckdb_column_logical_type(&res_copy, idx);
            descs[idx] = try LogicalTypeDesc.fromLogicalType(aa, lt, true);
        }

        const vecs: []VectorView = if (static_buf) |sb|
            if (sb.vectors.len >= col_count) sb.vectors[0..col_count] else (aa.alloc(VectorView, col_count) catch return Error.OutOfMemory)
        else if (static_vectors) |sv|
            if (sv.len >= col_count) sv[0..col_count] else (aa.alloc(VectorView, col_count) catch return Error.OutOfMemory)
        else
            aa.alloc(VectorView, col_count) catch return Error.OutOfMemory;

        for (0..col_count) |idx| {
            vecs[idx] = try VectorView.initTree(aa, &descs[idx]);
        }

        return .{
            .allocator = allocator,
            .arena = arena,
            .raw_result = res_copy,
            .owned_stmt = stmt_copy,
            .column_descs = descs,
            .column_names = names,
            .vectors = vecs,
        };
    }

    pub fn deinit(self: *StreamResult) void {
        if (self.active_chunk != null) {
            c.duckdb_destroy_data_chunk(&self.active_chunk);
            self.active_chunk = null;
        }
        c.duckdb_destroy_result(&self.raw_result);
        if (self.owned_stmt) |*s| {
            c.duckdb_destroy_prepare(s);
            self.owned_stmt = null;
        }
        self.arena.deinit();
    }

    pub fn columnCount(self: *const StreamResult) usize {
        return self.vectors.len;
    }

    pub fn columnName(self: *const StreamResult, idx: usize) []const u8 {
        return self.column_names[idx];
    }

    pub fn columnType(self: *const StreamResult, idx: usize) LogicalTypeDesc {
        return self.column_descs[idx];
    }

    pub fn rowsChanged(self: *mut_cast(StreamResult)) u64 {
        return c.duckdb_rows_changed(&self.raw_result);
    }

    /// Fetch the next vectorized `ChunkView` (up to 2048 rows) from DuckDB's streaming engine.
    /// Checks `duckdb_result_error` when `duckdb_fetch_chunk` returns `NULL` so mid-stream
    /// execution errors or `Conn.interrupt()` cancellations are never mistaken for clean EOF!
    pub fn nextChunk(self: *StreamResult) Error!?ChunkView {
        return self.nextChunkDiag(null);
    }

    pub fn nextChunkDiag(self: *StreamResult, diag: ?*?Diagnostic) Error!?ChunkView {
        if (self.active_chunk != null) {
            c.duckdb_destroy_data_chunk(&self.active_chunk);
            self.active_chunk = null;
        }
        if (self.exhausted) return null;

        while (true) {
            var chunk = c.duckdb_fetch_chunk(self.raw_result);
            if (chunk == null) {
                self.exhausted = true;
                if (c.duckdb_result_error(&self.raw_result)) |err_msg| {
                    const kind = ErrorKind.fromDuckDb(c.duckdb_result_error_type(&self.raw_result));
                    errors.setDiagnostic(self.allocator, diag, kind, err_msg);
                    return Error.ExecuteFailed;
                }
                return null;
            }

            const row_count: usize = @intCast(c.duckdb_data_chunk_get_size(chunk));
            if (row_count == 0) {
                c.duckdb_destroy_data_chunk(&chunk);
                continue;
            }

            for (self.vectors, 0..) |*vec, col_idx| {
                const raw_vec = c.duckdb_data_chunk_get_vector(chunk, col_idx);
                vec.bind(raw_vec, row_count);
            }

            self.active_chunk = chunk;
            self.current_chunk_rows = row_count;
            self.current_row = 0;

            return ChunkView{
                .row_count = row_count,
                .columns = self.vectors,
                .column_names = self.column_names,
            };
        }
    }

    /// Row-by-row convenience iterator layered directly over `nextChunk()`.
    pub fn nextRow(self: *StreamResult) Error!?RowView {
        return self.nextRowDiag(null);
    }

    pub fn nextRowDiag(self: *StreamResult, diag: ?*?Diagnostic) Error!?RowView {
        if (self.active_chunk == null or self.current_row >= self.current_chunk_rows) {
            const maybe_chunk = try self.nextChunkDiag(diag);
            if (maybe_chunk == null) return null;
        }
        const idx = self.current_row;
        self.current_row += 1;
        return RowView{
            .columns = self.vectors,
            .column_names = self.column_names,
            .row_idx = idx,
        };
    }

    /// Create a pre-resolved typed struct iterator that maps field names to column indices once.
    pub fn scanner(self: *StreamResult, comptime T: type) Error!StructScanner(T) {
        const st = @typeInfo(T).@"struct";
        var col_indices: [st.field_names.len]usize = undefined;
        if (st.is_tuple) {
            if (st.field_names.len > self.column_names.len) return Error.ColumnOutOfBounds;
            inline for (0..st.field_names.len) |fi| {
                col_indices[fi] = fi;
            }
        } else {
            inline for (st.field_names, 0..) |fname, fi| {
                col_indices[fi] = self.findColumnIndex(fname) orelse return Error.ColumnOutOfBounds;
            }
        }
        return .{
            .stream = self,
            .col_indices = col_indices,
        };
    }

    fn findColumnIndex(self: *const StreamResult, name: []const u8) ?usize {
        for (self.column_names, 0..) |cname, idx| {
            if (std.ascii.eqlIgnoreCase(cname, name)) return idx;
        }
        return null;
    }
};

fn mut_cast(comptime T: type) type {
    return T;
}
