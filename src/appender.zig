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

/// High-throughput vectorized `Appender` backed by `duckdb_data_chunk` + `duckdb_append_data_chunk`.
///
/// Instead of making N*M C API calls per row (`duckdb_append_int64`, `duckdb_end_row`),
/// `ChunkAppender` writes directly into pre-allocated 2048-row column buffers and flushes
/// full `duckdb_data_chunk` batches into DuckDB in one call.
pub const ChunkAppender = struct {
    allocator: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    raw_appender: c.duckdb_appender,
    chunk: c.duckdb_data_chunk,
    col_types: []c.duckdb_logical_type,
    col_type_ids: []types.TypeId,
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
        var schema_z: ?errors.StackZ = if (schema) |s| try errors.StackZ.init(allocator, s) else null;
        defer if (schema_z) |*sz| sz.deinit(allocator);

        var table_z = try errors.StackZ.init(allocator, table);
        defer table_z.deinit(allocator);

        const schema_ptr: [*c]const u8 = if (schema_z) |*sz| sz.rebind().ptr else null;
        var raw_appender: c.duckdb_appender = null;
        if (c.duckdb_appender_create(raw_conn, schema_ptr, table_z.rebind().ptr, &raw_appender) == c.DuckDBError) {
            captureAppenderError(allocator, raw_appender, diag);
            if (raw_appender != null) _ = c.duckdb_appender_destroy(&raw_appender);
            return Error.AppenderFailed;
        }
        errdefer _ = c.duckdb_appender_destroy(&raw_appender);

        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const aa = arena.allocator();

        const col_count: usize = @intCast(c.duckdb_appender_column_count(raw_appender));
        const col_types = aa.alloc(c.duckdb_logical_type, col_count) catch return Error.OutOfMemory;
        const col_type_ids = aa.alloc(types.TypeId, col_count) catch return Error.OutOfMemory;

        var initialized_types: usize = 0;
        errdefer {
            for (0..initialized_types) |idx| {
                c.duckdb_destroy_logical_type(&col_types[idx]);
            }
        }
        for (0..col_count) |idx| {
            col_types[idx] = c.duckdb_appender_column_type(raw_appender, idx);
            col_type_ids[idx] = types.TypeId.fromDuckDb(c.duckdb_get_type_id(col_types[idx]));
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
                if (type_id != .integer) return Error.TypeMismatch;
                writeScalar(i32, raw_ptr, row_idx, value);
            },
            i64 => {
                switch (type_id) {
                    .bigint, .timestamp, .timestamp_tz, .time => writeScalar(i64, raw_ptr, row_idx, value),
                    else => return Error.TypeMismatch,
                }
            },
            comptime_int => {
                switch (type_id) {
                    .tinyint => writeScalar(i8, raw_ptr, row_idx, @intCast(value)),
                    .smallint => writeScalar(i16, raw_ptr, row_idx, @intCast(value)),
                    .integer => writeScalar(i32, raw_ptr, row_idx, @intCast(value)),
                    .bigint, .timestamp, .timestamp_tz, .time => writeScalar(i64, raw_ptr, row_idx, @intCast(value)),
                    .utinyint => writeScalar(u8, raw_ptr, row_idx, @intCast(value)),
                    .usmallint => writeScalar(u16, raw_ptr, row_idx, @intCast(value)),
                    .uinteger => writeScalar(u32, raw_ptr, row_idx, @intCast(value)),
                    .ubigint => writeScalar(u64, raw_ptr, row_idx, @intCast(value)),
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
            types.Timestamp => {
                switch (type_id) {
                    .timestamp, .timestamp_tz => writeScalar(c.duckdb_timestamp, raw_ptr, row_idx, .{ .micros = value.micros }),
                    else => return Error.TypeMismatch,
                }
            },
            Blob => {
                if (type_id != .blob) return Error.TypeMismatch;
                const ptr: [*c]const u8 = if (value.bytes.len > 0) value.bytes.ptr else "";
                c.duckdb_vector_assign_string_element_len(vec, row_idx, ptr, value.bytes.len);
            },
            else => {
                if (comptime isByteSlice(V)) {
                    if (type_id != .varchar and type_id != .blob) return Error.TypeMismatch;
                    const slice: []const u8 = value;
                    const ptr: [*c]const u8 = if (slice.len > 0) slice.ptr else "";
                    // Uses DuckDB's UTF-8 validating assignment for safe string ingestion.
                    c.duckdb_vector_assign_string_element_len(vec, row_idx, ptr, slice.len);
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

inline fn writeScalar(comptime T: type, raw_ptr: *anyopaque, row_idx: usize, val: T) void {
    const typed: [*]T = @ptrCast(@alignCast(raw_ptr));
    typed[row_idx] = val;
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
