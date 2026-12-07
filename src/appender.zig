const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const types = @import("types.zig");

const Error = errors.Error;
const Diagnostic = errors.Diagnostic;
const ErrorKind = errors.ErrorKind;

/// Explicit blob wrapper to distinguish `BLOB` (`duckdb_bind_blob` / binary vector write)
/// from UTF-8 `VARCHAR` (`[]const u8`).
pub const Blob = struct {
    bytes: []const u8,
};

/// Column definition for `Conn.queryAppender` (`duckdb_appender_create_query`).
pub const QueryAppenderOptions = struct {
    /// Virtual table alias referenced inside the SQL query (defaults to `"appended_data"` when `null`).
    table_name: ?[]const u8 = null,
    /// Optional column names for the virtual table (defaults to `"col1"`, `"col2"`, ... when `null`).
    column_names: ?[]const []const u8 = null,
};

/// High-throughput vectorized `Appender` backed by `duckdb_data_chunk` + `duckdb_append_data_chunk`.
///
/// Supports:
/// - Standard tables (`conn.appender(schema, table)`)
/// - Attached 3-part catalogs such as Iceberg / S3 Tables / RDS (`conn.appenderCatalog(catalog, schema, table)`)
/// - Arbitrary DuckDB 2.0 DML / upsert / `MERGE INTO` queries (`conn.queryAppender(sql, col_types, opts)`)
/// - Row tuples (`appendRow`) AND zero-loop `@memcpy` columnar slice batches (`appendColumns`)
pub const ChunkAppender = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    raw_appender: c.duckdb_appender,
    chunk: c.duckdb_data_chunk,
    col_types: []c.duckdb_logical_type,
    col_type_ids: []types.TypeId,
    col_descs: []types.LogicalTypeDesc,
    vectors: []c.duckdb_vector,
    data_ptrs: []?*anyopaque,
    vector_capacity: usize,
    buffered_rows: usize = 0,
    closed: bool = false,

    pub fn init(
        allocator: std.mem.Allocator,
        raw_conn: c.duckdb_connection,
        schema: ?[]const u8,
        table: []const u8,
        diag: ?*?Diagnostic,
    ) Error!ChunkAppender {
        return initCatalog(allocator, raw_conn, null, schema, table, diag);
    }

    pub fn initCatalog(
        allocator: std.mem.Allocator,
        raw_conn: c.duckdb_connection,
        catalog: ?[]const u8,
        schema: ?[]const u8,
        table: []const u8,
        diag: ?*?Diagnostic,
    ) Error!ChunkAppender {
        var catalog_z: ?errors.StackZ = if (catalog) |cat| try errors.StackZ.init(allocator, cat) else null;
        defer if (catalog_z) |*cz| cz.deinit(allocator);

        var schema_z: ?errors.StackZ = if (schema) |s| try errors.StackZ.init(allocator, s) else null;
        defer if (schema_z) |*sz| sz.deinit(allocator);

        var table_z = try errors.StackZ.init(allocator, table);
        defer table_z.deinit(allocator);

        const catalog_ptr: [*c]const u8 = if (catalog_z) |*cz| cz.rebind().ptr else null;
        const schema_ptr: [*c]const u8 = if (schema_z) |*sz| sz.rebind().ptr else null;

        var raw_appender: c.duckdb_appender = null;
        const rc = if (catalog_ptr != null)
            c.duckdb_appender_create_ext(raw_conn, catalog_ptr, schema_ptr, table_z.rebind().ptr, &raw_appender)
        else
            c.duckdb_appender_create(raw_conn, schema_ptr, table_z.rebind().ptr, &raw_appender);

        if (rc == c.DuckDBError) {
            captureAppenderError(allocator, raw_appender, diag);
            if (raw_appender != null) _ = c.duckdb_appender_destroy(&raw_appender);
            return Error.AppenderFailed;
        }

        return finishFromRaw(allocator, raw_appender, null);
    }

    /// Create a DuckDB 2.0 query-backed `ChunkAppender` (`duckdb_appender_create_query`) that streams
    /// 2048-row `DataChunk`s directly into an `INSERT ... ON CONFLICT DO UPDATE`, `MERGE INTO`,
    /// `UPDATE`, or `DELETE` statement referencing `appended_data` (or `opts.table_name`).
    pub fn initQuery(
        allocator: std.mem.Allocator,
        raw_conn: c.duckdb_connection,
        query: []const u8,
        column_types: []const types.TypeId,
        opts: QueryAppenderOptions,
        diag: ?*?Diagnostic,
    ) Error!ChunkAppender {
        if (column_types.len == 0) return Error.InvalidFormat;
        if (opts.column_names) |names| {
            if (names.len != column_types.len) return Error.InvalidFormat;
        }

        var query_z = try errors.StackZ.init(allocator, query);
        defer query_z.deinit(allocator);

        var table_z: ?errors.StackZ = if (opts.table_name) |tn| try errors.StackZ.init(allocator, tn) else null;
        defer if (table_z) |*tz| tz.deinit(allocator);

        var tmp_arena = std.heap.ArenaAllocator.init(allocator);
        defer tmp_arena.deinit();
        const ta = tmp_arena.allocator();

        const raw_types = ta.alloc(c.duckdb_logical_type, column_types.len) catch return Error.OutOfMemory;
        var created_types: usize = 0;
        defer {
            for (0..created_types) |idx| {
                c.duckdb_destroy_logical_type(&raw_types[idx]);
            }
        }
        for (column_types, 0..) |tid, idx| {
            const duck_t = tid.toDuckDb() orelse return Error.TypeMismatch;
            if (tid == .decimal) return Error.TypeMismatch;
            raw_types[idx] = c.duckdb_create_logical_type(duck_t);
            if (raw_types[idx] == null) return Error.AppenderFailed;
            created_types += 1;
        }

        var c_col_names_ptr: [*c][*c]const u8 = null;
        if (opts.column_names) |names| {
            const ptrs = ta.alloc([*c]const u8, names.len) catch return Error.OutOfMemory;
            for (names, 0..) |name, idx| {
                if (std.mem.indexOfScalar(u8, name, 0) != null) return Error.NulByteInInput;
                const z = ta.dupeSentinel(u8, name, 0) catch return Error.OutOfMemory;
                ptrs[idx] = z.ptr;
            }
            c_col_names_ptr = ptrs.ptr;
        }

        const table_ptr: [*c]const u8 = if (table_z) |*tz| tz.rebind().ptr else null;

        var raw_appender: c.duckdb_appender = null;
        if (c.duckdb_appender_create_query(
            raw_conn,
            query_z.rebind().ptr,
            column_types.len,
            raw_types.ptr,
            table_ptr,
            c_col_names_ptr,
            &raw_appender,
        ) == c.DuckDBError) {
            captureAppenderError(allocator, raw_appender, diag);
            if (raw_appender != null) _ = c.duckdb_appender_destroy(&raw_appender);
            return Error.AppenderFailed;
        }

        return finishFromRaw(allocator, raw_appender, raw_types);
    }

    fn finishFromRaw(
        allocator: std.mem.Allocator,
        raw_appender_in: c.duckdb_appender,
        fallback_types: ?[]const c.duckdb_logical_type,
    ) Error!ChunkAppender {
        var raw_appender = raw_appender_in;
        errdefer _ = c.duckdb_appender_destroy(&raw_appender);

        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const aa = arena.allocator();

        const reported_count: usize = @intCast(c.duckdb_appender_column_count(raw_appender));
        const col_count: usize = if (reported_count > 0)
            reported_count
        else if (fallback_types) |ft|
            ft.len
        else
            0;

        const col_types = aa.alloc(c.duckdb_logical_type, col_count) catch return Error.OutOfMemory;
        const col_type_ids = aa.alloc(types.TypeId, col_count) catch return Error.OutOfMemory;
        const col_descs = aa.alloc(types.LogicalTypeDesc, col_count) catch return Error.OutOfMemory;

        var initialized_types: usize = 0;
        errdefer {
            for (0..initialized_types) |idx| {
                c.duckdb_destroy_logical_type(&col_types[idx]);
            }
        }
        for (0..col_count) |idx| {
            col_types[idx] = if (reported_count > 0)
                c.duckdb_appender_column_type(raw_appender, idx)
            else blk: {
                const src_id = c.duckdb_get_type_id(fallback_types.?[idx]);
                break :blk c.duckdb_create_logical_type(src_id);
            };
            col_type_ids[idx] = types.TypeId.fromDuckDb(c.duckdb_get_type_id(col_types[idx]));
            col_descs[idx] = try types.LogicalTypeDesc.fromLogicalType(aa, col_types[idx], false);
            initialized_types += 1;
        }

        var chunk = c.duckdb_create_data_chunk(col_types.ptr, col_count);
        if (chunk == null) return Error.AppenderFailed;
        errdefer c.duckdb_destroy_data_chunk(&chunk);

        const vectors = aa.alloc(c.duckdb_vector, col_count) catch return Error.OutOfMemory;
        const data_ptrs = aa.alloc(?*anyopaque, col_count) catch return Error.OutOfMemory;

        for (0..col_count) |idx| {
            vectors[idx] = c.duckdb_data_chunk_get_vector(chunk, idx);
            data_ptrs[idx] = c.duckdb_vector_get_data(vectors[idx]);
        }

        return .{
            .allocator = allocator,
            .arena = arena,
            .raw_appender = raw_appender,
            .chunk = chunk,
            .col_types = col_types,
            .col_type_ids = col_type_ids,
            .col_descs = col_descs,
            .vectors = vectors,
            .data_ptrs = data_ptrs,
            .vector_capacity = @intCast(c.duckdb_vector_size()),
        };
    }

    pub fn deinit(self: *ChunkAppender) void {
        if (self.chunk != null) {
            c.duckdb_destroy_data_chunk(&self.chunk);
            self.chunk = null;
        }
        for (self.col_types) |*lt| {
            c.duckdb_destroy_logical_type(lt);
        }
        if (self.raw_appender != null) {
            _ = c.duckdb_appender_destroy(&self.raw_appender);
            self.raw_appender = null;
        }
        self.arena.deinit();
    }

    /// Append one tuple/struct row into the in-memory `DataChunk`, automatically flushing
    /// when the 2048-row vector fills up.
    pub fn appendRow(self: *ChunkAppender, row: anytype) Error!void {
        return self.appendRowDiag(row, null);
    }

    pub fn appendRowDiag(self: *ChunkAppender, row: anytype, diag: ?*?Diagnostic) Error!void {
        const RowT = @TypeOf(row);
        const info = @typeInfo(RowT);
        if (info != .@"struct") @compileError("ChunkAppender.appendRow expects a tuple or struct");

        const field_names = info.@"struct".field_names;
        if (field_names.len != self.vectors.len) return Error.ColumnOutOfBounds;

        const r = self.buffered_rows;
        inline for (field_names, 0..) |fname, col_idx| {
            try self.writeCell(col_idx, r, @field(row, fname));
        }

        self.buffered_rows = r + 1;
        if (self.buffered_rows == self.vector_capacity) {
            try self.flushChunkDiag(diag);
        }
    }

    /// Bulk columnar slice ingestion: copies contiguous Zig slices (`[]const i64`, `[]const f64`,
    /// `[]const Date`, `[]const []const u8`, `[]const ?T`, etc.) into 2048-row `DataChunk` buffers.
    ///
    /// Non-nullable fixed-width numeric and temporal slices use direct `@memcpy` into DuckDB's
    /// vector memory without per-row loops or per-cell type dispatch.
    pub fn appendColumns(self: *ChunkAppender, columns: anytype) Error!void {
        return self.appendColumnsDiag(columns, null);
    }

    pub fn appendColumnsDiag(self: *ChunkAppender, columns: anytype, diag: ?*?Diagnostic) Error!void {
        const ColsT = @TypeOf(columns);
        const info = @typeInfo(ColsT);
        if (info != .@"struct") @compileError("ChunkAppender.appendColumns expects a tuple of slices");

        const field_names = info.@"struct".field_names;
        if (field_names.len != self.vectors.len) return Error.ColumnOutOfBounds;
        if (field_names.len == 0) return;

        const batch_len: usize = @field(columns, field_names[0]).len;
        inline for (field_names[1..]) |fname| {
            if (@field(columns, fname).len != batch_len) return Error.InvalidFormat;
        }
        if (batch_len == 0) return;

        // Validate fixed-width `@memcpy`-eligible column types once upfront before touching buffers.
        inline for (field_names, 0..) |fname, col_idx| {
            const SliceT = @TypeOf(@field(columns, fname));
            const ElemT = sliceElementType(SliceT);
            if (comptime isDirectMemcpyScalar(ElemT)) {
                if (!matchesDirectAppenderScalar(ElemT, self.col_type_ids[col_idx])) {
                    return Error.TypeMismatch;
                }
            }
        }

        var offset: usize = 0;
        while (offset < batch_len) {
            const space = self.vector_capacity - self.buffered_rows;
            const take = @min(space, batch_len - offset);
            const dst_row = self.buffered_rows;

            inline for (field_names, 0..) |fname, col_idx| {
                const col_slice = @field(columns, fname);
                const ElemT = sliceElementType(@TypeOf(col_slice));
                if (comptime isDirectMemcpyScalar(ElemT)) {
                    const dst: [*]ElemT = @ptrCast(@alignCast(self.data_ptrs[col_idx].?));
                    @memcpy(dst[dst_row .. dst_row + take], col_slice[offset .. offset + take]);
                } else {
                    for (0..take) |i| {
                        const elem = col_slice[offset + i];
                        if (comptime ElemT == []const u8) {
                            const tid = self.col_type_ids[col_idx];
                            if (tid != .varchar and tid != .blob) return Error.TypeMismatch;
                            writeDuckString(self.vectors[col_idx], self.data_ptrs[col_idx].?, dst_row + i, elem, tid == .varchar);
                        } else {
                            try self.writeCell(col_idx, dst_row + i, elem);
                        }
                    }
                }
            }

            self.buffered_rows += take;
            offset += take;
            if (self.buffered_rows == self.vector_capacity) {
                try self.flushChunkDiag(diag);
            }
        }
    }

    /// Flush buffered rows in the current `DataChunk` and flush the DuckDB appender to the table.
    pub fn flush(self: *ChunkAppender) Error!void {
        return self.flushDiag(null);
    }

    pub fn flushDiag(self: *ChunkAppender, diag: ?*?Diagnostic) Error!void {
        if (self.buffered_rows > 0) {
            try self.flushChunkDiag(diag);
        }
        if (c.duckdb_appender_flush(self.raw_appender) == c.DuckDBError) {
            captureAppenderError(self.allocator, self.raw_appender, diag);
            return Error.AppenderFailed;
        }
    }

    /// Flush all remaining rows and close the DuckDB appender cleanly.
    pub fn close(self: *ChunkAppender) Error!void {
        return self.closeDiag(null);
    }

    pub fn closeDiag(self: *ChunkAppender, diag: ?*?Diagnostic) Error!void {
        if (self.closed) return;
        if (self.buffered_rows > 0) {
            try self.flushChunkDiag(diag);
        }
        self.closed = true;
        if (c.duckdb_appender_close(self.raw_appender) == c.DuckDBError) {
            captureAppenderError(self.allocator, self.raw_appender, diag);
            return Error.AppenderFailed;
        }
    }

    fn flushChunkDiag(self: *ChunkAppender, diag: ?*?Diagnostic) Error!void {
        if (self.buffered_rows == 0) return;
        c.duckdb_data_chunk_set_size(self.chunk, self.buffered_rows);
        if (c.duckdb_append_data_chunk(self.raw_appender, self.chunk) == c.DuckDBError) {
            captureAppenderError(self.allocator, self.raw_appender, diag);
            return Error.AppenderFailed;
        }
        c.duckdb_data_chunk_reset(self.chunk);
        for (0..self.vectors.len) |idx| {
            self.vectors[idx] = c.duckdb_data_chunk_get_vector(self.chunk, idx);
            self.data_ptrs[idx] = c.duckdb_vector_get_data(self.vectors[idx]);
        }
        self.buffered_rows = 0;
    }

    fn writeCell(self: *ChunkAppender, col_idx: usize, row_idx: usize, value: anytype) Error!void {
        const V = @TypeOf(value);
        if (V == @TypeOf(null)) {
            self.setNull(col_idx, row_idx);
            return;
        }
        if (@typeInfo(V) == .optional) {
            if (value) |unwrapped| {
                return self.writeCell(col_idx, row_idx, unwrapped);
            } else {
                self.setNull(col_idx, row_idx);
                return;
            }
        }

        const type_id = self.col_type_ids[col_idx];
        const vec = self.vectors[col_idx];
        const raw_ptr = self.data_ptrs[col_idx].?;

        switch (V) {
            bool => {
                if (type_id != .boolean) return Error.TypeMismatch;
                writeScalar(bool, raw_ptr, row_idx, value);
            },
            i8 => {
                if (type_id != .tinyint) return Error.TypeMismatch;
                writeScalar(i8, raw_ptr, row_idx, value);
            },
            i16 => {
                if (type_id != .smallint) return Error.TypeMismatch;
                writeScalar(i16, raw_ptr, row_idx, value);
            },
            i32 => {
                if (type_id != .integer and type_id != .date) return Error.TypeMismatch;
                writeScalar(i32, raw_ptr, row_idx, value);
            },
            i64 => {
                switch (type_id) {
                    .bigint, .timestamp, .timestamp_tz, .timestamp_s, .timestamp_ms, .timestamp_ns, .time => {
                        writeScalar(i64, raw_ptr, row_idx, value);
                    },
                    else => return Error.TypeMismatch,
                }
            },
            i128 => {
                if (type_id != .hugeint) return Error.TypeMismatch;
                writeScalar(c.duckdb_hugeint, raw_ptr, row_idx, types.i128ToHugeint(value));
            },
            u128 => {
                if (type_id != .uhugeint) return Error.TypeMismatch;
                writeScalar(c.duckdb_uhugeint, raw_ptr, row_idx, types.u128ToUhugeint(value));
            },
            comptime_int => {
                switch (type_id) {
                    .tinyint => writeScalar(i8, raw_ptr, row_idx, std.math.cast(i8, value) orelse return Error.Overflow),
                    .smallint => writeScalar(i16, raw_ptr, row_idx, std.math.cast(i16, value) orelse return Error.Overflow),
                    .integer, .date => writeScalar(i32, raw_ptr, row_idx, std.math.cast(i32, value) orelse return Error.Overflow),
                    .bigint, .timestamp, .timestamp_tz, .timestamp_s, .timestamp_ms, .timestamp_ns, .time => {
                        writeScalar(i64, raw_ptr, row_idx, std.math.cast(i64, value) orelse return Error.Overflow);
                    },
                    .hugeint => writeScalar(c.duckdb_hugeint, raw_ptr, row_idx, types.i128ToHugeint(std.math.cast(i128, value) orelse return Error.Overflow)),
                    .utinyint => writeScalar(u8, raw_ptr, row_idx, std.math.cast(u8, value) orelse return Error.Overflow),
                    .usmallint => writeScalar(u16, raw_ptr, row_idx, std.math.cast(u16, value) orelse return Error.Overflow),
                    .uinteger => writeScalar(u32, raw_ptr, row_idx, std.math.cast(u32, value) orelse return Error.Overflow),
                    .ubigint => writeScalar(u64, raw_ptr, row_idx, std.math.cast(u64, value) orelse return Error.Overflow),
                    .uhugeint => writeScalar(c.duckdb_uhugeint, raw_ptr, row_idx, types.u128ToUhugeint(std.math.cast(u128, value) orelse return Error.Overflow)),
                    else => return Error.TypeMismatch,
                }
            },
            u8 => {
                if (type_id != .utinyint) return Error.TypeMismatch;
                writeScalar(u8, raw_ptr, row_idx, value);
            },
            u16 => {
                if (type_id != .usmallint) return Error.TypeMismatch;
                writeScalar(u16, raw_ptr, row_idx, value);
            },
            u32 => {
                if (type_id != .uinteger) return Error.TypeMismatch;
                writeScalar(u32, raw_ptr, row_idx, value);
            },
            u64 => {
                if (type_id != .ubigint) return Error.TypeMismatch;
                writeScalar(u64, raw_ptr, row_idx, value);
            },
            f32 => {
                if (type_id != .float) return Error.TypeMismatch;
                writeScalar(f32, raw_ptr, row_idx, value);
            },
            f64, comptime_float => {
                switch (type_id) {
                    .double => writeScalar(f64, raw_ptr, row_idx, @floatCast(value)),
                    .float => writeScalar(f32, raw_ptr, row_idx, @floatCast(value)),
                    else => return Error.TypeMismatch,
                }
            },
            types.Uuid => {
                if (type_id != .uuid) return Error.TypeMismatch;
                writeScalar(c.duckdb_hugeint, raw_ptr, row_idx, value.toHugeint());
            },
            types.Date => {
                if (type_id != .date) return Error.TypeMismatch;
                writeScalar(c.duckdb_date, raw_ptr, row_idx, .{ .days = value.days });
            },
            types.Time => {
                if (type_id != .time) return Error.TypeMismatch;
                writeScalar(c.duckdb_time, raw_ptr, row_idx, .{ .micros = value.micros });
            },
            types.Timestamp => {
                switch (type_id) {
                    .timestamp, .timestamp_tz => writeScalar(c.duckdb_timestamp, raw_ptr, row_idx, .{ .micros = value.micros }),
                    .timestamp_s => writeScalar(i64, raw_ptr, row_idx, @divTrunc(value.micros, 1_000_000)),
                    .timestamp_ms => writeScalar(i64, raw_ptr, row_idx, @divTrunc(value.micros, 1_000)),
                    .timestamp_ns => writeScalar(i64, raw_ptr, row_idx, std.math.mul(i64, value.micros, 1_000) catch return Error.Overflow),
                    else => return Error.TypeMismatch,
                }
            },
            types.Interval => {
                if (type_id != .interval) return Error.TypeMismatch;
                writeScalar(c.duckdb_interval, raw_ptr, row_idx, .{
                    .months = value.months,
                    .days = value.days,
                    .micros = value.micros,
                });
            },
            types.Decimal => {
                switch (self.col_descs[col_idx]) {
                    .decimal => |d| {
                        if (value.scale != d.scale) return Error.TypeMismatch;
                        switch (d.storage) {
                            .smallint => writeScalar(i16, raw_ptr, row_idx, std.math.cast(i16, value.unscaled) orelse return Error.Overflow),
                            .integer => writeScalar(i32, raw_ptr, row_idx, std.math.cast(i32, value.unscaled) orelse return Error.Overflow),
                            .bigint => writeScalar(i64, raw_ptr, row_idx, std.math.cast(i64, value.unscaled) orelse return Error.Overflow),
                            .hugeint => writeScalar(c.duckdb_hugeint, raw_ptr, row_idx, types.i128ToHugeint(value.unscaled)),
                            else => return Error.TypeMismatch,
                        }
                    },
                    else => return Error.TypeMismatch,
                }
            },
            Blob => {
                if (type_id != .blob) return Error.TypeMismatch;
                writeDuckString(vec, raw_ptr, row_idx, value.bytes, false);
            },
            else => {
                if (comptime isByteSlice(V)) {
                    if (type_id != .varchar and type_id != .blob) return Error.TypeMismatch;
                    const slice: []const u8 = value;
                    writeDuckString(vec, raw_ptr, row_idx, slice, type_id == .varchar);
                    return;
                }
                return Error.TypeMismatch;
            },
        }
    }

    fn setNull(self: *ChunkAppender, col_idx: usize, row_idx: usize) void {
        const vec = self.vectors[col_idx];
        c.duckdb_vector_ensure_validity_writable(vec);
        const mask = c.duckdb_vector_get_validity(vec);
        const word = &mask[row_idx >> 6];
        const bit: u6 = @truncate(row_idx & 63);
        word.* &= ~(@as(u64, 1) << bit);
    }
};

fn sliceElementType(comptime SliceT: type) type {
    return switch (@typeInfo(SliceT)) {
        .pointer => |p| switch (p.size) {
            .slice => p.child,
            .one => switch (@typeInfo(p.child)) {
                .array => |arr| arr.child,
                else => @compileError("appendColumns expects slices or pointers to arrays, got " ++ @typeName(SliceT)),
            },
            else => @compileError("appendColumns expects slices, got " ++ @typeName(SliceT)),
        },
        else => @compileError("appendColumns expects slices, got " ++ @typeName(SliceT)),
    };
}

fn isDirectMemcpyScalar(comptime T: type) bool {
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
        => true,
        else => false,
    };
}

fn matchesDirectAppenderScalar(comptime T: type, type_id: types.TypeId) bool {
    return switch (T) {
        bool => type_id == .boolean,
        i8 => type_id == .tinyint,
        i16 => type_id == .smallint,
        i32 => type_id == .integer or type_id == .date,
        i64 => switch (type_id) {
            .bigint, .timestamp, .timestamp_tz, .timestamp_s, .timestamp_ms, .timestamp_ns, .time => true,
            else => false,
        },
        u8 => type_id == .utinyint,
        u16 => type_id == .usmallint,
        u32 => type_id == .uinteger,
        u64 => type_id == .ubigint,
        f32 => type_id == .float,
        f64 => type_id == .double,
        types.Date => type_id == .date,
        types.Time => type_id == .time,
        types.Timestamp => type_id == .timestamp or type_id == .timestamp_tz,
        types.Interval => type_id == .interval,
        else => false,
    };
}

inline fn writeScalar(comptime T: type, raw_ptr: *anyopaque, row_idx: usize, val: T) void {
    const typed: [*]T = @ptrCast(@alignCast(raw_ptr));
    typed[row_idx] = val;
}

/// Fast-path inline `duckdb_string_t` write for short (`<= 12` byte) ASCII strings and blobs.
/// Zero-fills trailing bytes to preserve DuckDB's 16-byte word-equality invariant on `string_t`,
/// and delegates `> 12` byte or non-ASCII UTF-8 strings to `duckdb_vector_assign_string_element_len`.
inline fn writeDuckString(
    vec: c.duckdb_vector,
    raw_ptr: *anyopaque,
    row_idx: usize,
    slice: []const u8,
    require_ascii_utf8: bool,
) void {
    if (slice.len <= 12 and (!require_ascii_utf8 or isAllAscii(slice))) {
        var entry = std.mem.zeroes(c.duckdb_string_t);
        entry.value.inlined.length = @intCast(slice.len);
        if (slice.len > 0) {
            const dst: [*]u8 = @ptrCast(&entry.value.inlined.inlined);
            @memcpy(dst[0..slice.len], slice);
        }
        const slots: [*]c.duckdb_string_t = @ptrCast(@alignCast(raw_ptr));
        slots[row_idx] = entry;
        return;
    }
    const ptr: [*c]const u8 = if (slice.len > 0) slice.ptr else "";
    c.duckdb_vector_assign_string_element_len(vec, row_idx, ptr, slice.len);
}

inline fn isAllAscii(slice: []const u8) bool {
    var acc: u8 = 0;
    for (slice) |b| acc |= b;
    return (acc & 0x80) == 0;
}

fn isByteSlice(comptime T: type) bool {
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

fn captureAppenderError(
    allocator: std.mem.Allocator,
    raw_appender: c.duckdb_appender,
    diag: ?*?Diagnostic,
) void {
    if (diag == null or raw_appender == null) return;
    var err_data = c.duckdb_appender_error_data(raw_appender);
    if (err_data == null) return;
    defer c.duckdb_destroy_error_data(&err_data);
    const kind = ErrorKind.fromDuckDb(c.duckdb_error_data_error_type(err_data));
    const msg = c.duckdb_error_data_message(err_data);
    errors.setDiagnostic(allocator, diag, kind, msg);
}
