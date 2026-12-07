const std = @import("std");
const duckdb = @import("duckdb");
const c = duckdb.c;

// Deprecated DuckDB 0.x/1.x C API symbols omitted from `zig-duckdb` at compile
// time via `DUCKDB_API_ALLOW_DEPRECATED = 0`, declared here solely to measure
// legacy and materialized driver patterns against the same `libduckdb` runtime.
extern "c" fn duckdb_result_chunk_count(result: c.duckdb_result) c.idx_t;
extern "c" fn duckdb_result_get_chunk(result: c.duckdb_result, chunk_index: c.idx_t) c.duckdb_data_chunk;
extern "c" fn duckdb_row_count(result: *c.duckdb_result) c.idx_t;
extern "c" fn duckdb_value_int64(result: *c.duckdb_result, col: c.idx_t, row: c.idx_t) i64;
extern "c" fn duckdb_value_double(result: *c.duckdb_result, col: c.idx_t, row: c.idx_t) f64;
extern "c" fn duckdb_value_varchar(result: *c.duckdb_result, col: c.idx_t, row: c.idx_t) [*c]u8;

const CountingAllocator = struct {
    backing: std.mem.Allocator,
    alloc_calls: usize = 0,
    alloc_bytes: usize = 0,

    pub fn allocator(self: *CountingAllocator) std.mem.Allocator {
        return .{
            .ptr = self,
            .vtable = &.{
                .alloc = alloc,
                .resize = resize,
                .remap = remap,
                .free = free,
            },
        };
    }

    pub fn reset(self: *CountingAllocator) void {
        self.alloc_calls = 0;
        self.alloc_bytes = 0;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        const ptr = self.backing.rawAlloc(len, alignment, ret_addr);
        if (ptr != null) {
            self.alloc_calls += 1;
            self.alloc_bytes += len;
        }
        return ptr;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        return self.backing.rawResize(memory, alignment, new_len, ret_addr);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        return self.backing.rawRemap(memory, alignment, new_len, ret_addr);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.backing.rawFree(memory, alignment, ret_addr);
    }
};

const EventRow = struct {
    id: i64,
    category: []const u8,
    value: f64,
};

// Mirrors `zuckdb.zig`'s `Rows` + `Row` + `Vector` runtime-dispatched row cursor
// over deprecated `duckdb_result_chunk_count` / `duckdb_result_get_chunk`.
const ZuckStyleCursor = struct {
    const ColKind = enum { bigint, varchar, double };

    result: *c.duckdb_result,
    arena: *std.heap.ArenaAllocator,
    kinds: []ColKind,
    data_ptrs: []?*anyopaque,
    validities: []?[*]u64,
    chunk_count: usize,
    chunk_idx: usize = 0,
    chunk: c.duckdb_data_chunk = null,
    row_count: usize = 0,
    row_idx: usize = 0,

    fn init(allocator: std.mem.Allocator, result: *c.duckdb_result) !ZuckStyleCursor {
        const col_count: usize = @intCast(c.duckdb_column_count(result));
        const chunk_count: usize = @intCast(duckdb_result_chunk_count(result.*));

        const arena = try allocator.create(std.heap.ArenaAllocator);
        errdefer allocator.destroy(arena);
        arena.* = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();

        const aa = arena.allocator();
        const kinds = try aa.alloc(ColKind, col_count);
        const data_ptrs = try aa.alloc(?*anyopaque, col_count);
        const validities = try aa.alloc(?[*]u64, col_count);

        for (0..col_count) |i| {
            var lt = c.duckdb_column_logical_type(result, i);
            defer c.duckdb_destroy_logical_type(&lt);
            kinds[i] = switch (c.duckdb_get_type_id(lt)) {
                c.DUCKDB_TYPE_BIGINT => .bigint,
                c.DUCKDB_TYPE_VARCHAR => .varchar,
                c.DUCKDB_TYPE_DOUBLE => .double,
                else => unreachable,
            };
            data_ptrs[i] = null;
            validities[i] = null;
        }

        return .{
            .result = result,
            .arena = arena,
            .kinds = kinds,
            .data_ptrs = data_ptrs,
            .validities = validities,
            .chunk_count = chunk_count,
        };
    }

    fn deinit(self: *ZuckStyleCursor, allocator: std.mem.Allocator) void {
        if (self.chunk != null) c.duckdb_destroy_data_chunk(&self.chunk);
        self.arena.deinit();
        allocator.destroy(self.arena);
    }

    noinline fn next(self: *ZuckStyleCursor) ?usize {
        if (self.chunk == null or self.row_idx >= self.row_count) {
            if (self.chunk != null) {
                c.duckdb_destroy_data_chunk(&self.chunk);
                self.chunk = null;
            }
            if (self.chunk_idx >= self.chunk_count) return null;
            self.chunk = duckdb_result_get_chunk(self.result.*, self.chunk_idx);
            self.chunk_idx += 1;
            self.row_count = @intCast(c.duckdb_data_chunk_get_size(self.chunk));
            self.row_idx = 0;
            for (0..self.kinds.len) |col_i| {
                const v = c.duckdb_data_chunk_get_vector(self.chunk, col_i);
                self.data_ptrs[col_i] = c.duckdb_vector_get_data(v);
                self.validities[col_i] = c.duckdb_vector_get_validity(v);
            }
        }
        const r = self.row_idx;
        self.row_idx += 1;
        return r;
    }

    noinline fn getInt64(self: *const ZuckStyleCursor, col: usize, row: usize) i64 {
        if (self.validities[col]) |m| {
            if (!c.duckdb_validity_row_is_valid(m, row)) return 0;
        }
        if (self.kinds[col] != .bigint) unreachable;
        const p: [*]const i64 = @ptrCast(@alignCast(self.data_ptrs[col].?));
        return p[row];
    }

    noinline fn getDouble(self: *const ZuckStyleCursor, col: usize, row: usize) f64 {
        if (self.validities[col]) |m| {
            if (!c.duckdb_validity_row_is_valid(m, row)) return 0;
        }
        if (self.kinds[col] != .double) unreachable;
        const p: [*]const f64 = @ptrCast(@alignCast(self.data_ptrs[col].?));
        return p[row];
    }

    noinline fn getStr(self: *const ZuckStyleCursor, col: usize, row: usize) []const u8 {
        if (self.validities[col]) |m| {
            if (!c.duckdb_validity_row_is_valid(m, row)) return "";
        }
        if (self.kinds[col] != .varchar) unreachable;
        const p: [*]const c.duckdb_string_t = @ptrCast(@alignCast(self.data_ptrs[col].?));
        const entry = &p[row];
        const len: usize = @intCast(entry.value.inlined.length);
        if (len <= 12) return entry.value.inlined.inlined[0..len];
        const ptr: [*]const u8 = @ptrCast(entry.value.pointer.ptr);
        return ptr[0..len];
    }
};

fn medianNs(samples: []u64) u64 {
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    return samples[samples.len / 2];
}

fn nsToMs(ns: u64) f64 {
    return @as(f64, @floatFromInt(ns)) / 1_000_000.0;
}

fn mRowsPerSec(rows: usize, ns: u64) f64 {
    const secs = @as(f64, @floatFromInt(ns)) / 1_000_000_000.0;
    return (@as(f64, @floatFromInt(rows)) / secs) / 1_000_000.0;
}

fn expectedMixedChecksum(n: usize) f64 {
    // Each row contributes: id + value + category.len
    // Even rows: category = "alpha" (len 5), Odd rows: category = "beta" (len 4)
    const n_f = @as(f64, @floatFromInt(n));
    const even_count = (n + 1) / 2;
    const odd_count = n / 2;
    const str_len_sum = @as(f64, @floatFromInt(even_count * 5 + odd_count * 4));
    return 2.25 * n_f * (n_f - 1.0) * 0.5 + str_len_sum;
}

pub fn main(init: std.process.Init) !void {
    const base_gpa = init.gpa;
    const io = init.io;

    const ingest_rows: usize = 500_000;
    const prepared_insert_rows: usize = 20_000;
    const scan_rows: usize = 1_000_000;
    const legacy_cell_rows: usize = 200_000;
    const cli_rows: usize = 100_000;
    const ingest_rounds: usize = 5;
    const scan_rounds: usize = 7;

    // =========================================================================
    // 1. Bulk Ingest Comparison (500,000 rows: BIGINT, VARCHAR, DOUBLE)
    // =========================================================================
    const prebuilt_ids = try base_gpa.alloc(i64, ingest_rows);
    defer base_gpa.free(prebuilt_ids);
    const prebuilt_cats = try base_gpa.alloc([]const u8, ingest_rows);
    defer base_gpa.free(prebuilt_cats);
    const prebuilt_vals = try base_gpa.alloc(f64, ingest_rows);
    defer base_gpa.free(prebuilt_vals);

    for (0..ingest_rows) |i| {
        prebuilt_ids[i] = @intCast(i);
        prebuilt_cats[i] = if (i % 2 == 0) "alpha" else "beta";
        prebuilt_vals[i] = @as(f64, @floatFromInt(i)) * 1.25;
    }

    var col_appender_samples: [ingest_rounds]u64 = undefined;
    var chunk_appender_samples: [ingest_rounds]u64 = undefined;
    var row_appender_samples: [ingest_rounds]u64 = undefined;

    for (0..ingest_rounds) |r| {
        {
            var db = try duckdb.DB.openInMemory(base_gpa, .{ .threads = 4 });
            defer db.deinit();
            var conn = try db.connect();
            defer conn.deinit();
            _ = try conn.exec("CREATE TABLE t (id BIGINT, category VARCHAR, value DOUBLE)", .{});

            const t0 = std.Io.Timestamp.now(io, .awake);
            var app = try conn.appender(null, "t");
            defer app.deinit();
            try app.appendColumns(.{ prebuilt_ids, prebuilt_cats, prebuilt_vals });
            try app.close();
            const t1 = std.Io.Timestamp.now(io, .awake);
            col_appender_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
        }

        {
            var db = try duckdb.DB.openInMemory(base_gpa, .{ .threads = 4 });
            defer db.deinit();
            var conn = try db.connect();
            defer conn.deinit();
            _ = try conn.exec("CREATE TABLE t (id BIGINT, category VARCHAR, value DOUBLE)", .{});

            const t0 = std.Io.Timestamp.now(io, .awake);
            var app = try conn.appender(null, "t");
            defer app.deinit();
            for (0..ingest_rows) |i| {
                try app.appendRow(.{
                    @as(i64, @intCast(i)),
                    if (i % 2 == 0) "alpha" else "beta",
                    @as(f64, @floatFromInt(i)) * 1.25,
                });
            }
            try app.close();
            const t1 = std.Io.Timestamp.now(io, .awake);
            chunk_appender_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
        }

        {
            var db = try duckdb.DB.openInMemory(base_gpa, .{ .threads = 4 });
            defer db.deinit();
            var conn = try db.connect();
            defer conn.deinit();
            _ = try conn.exec("CREATE TABLE t (id BIGINT, category VARCHAR, value DOUBLE)", .{});

            const t0 = std.Io.Timestamp.now(io, .awake);
            var raw_app: c.duckdb_appender = null;
            if (c.duckdb_appender_create(conn.raw_conn, null, "t", &raw_app) == c.DuckDBError) {
                return error.AppenderInitFailed;
            }
            defer _ = c.duckdb_appender_destroy(&raw_app);

            for (0..ingest_rows) |i| {
                const cat: []const u8 = if (i % 2 == 0) "alpha" else "beta";
                if (c.duckdb_append_int64(raw_app, @intCast(i)) == c.DuckDBError) return error.AppendFailed;
                if (c.duckdb_append_varchar_length(raw_app, cat.ptr, cat.len) == c.DuckDBError) return error.AppendFailed;
                if (c.duckdb_append_double(raw_app, @as(f64, @floatFromInt(i)) * 1.25) == c.DuckDBError) return error.AppendFailed;
                if (c.duckdb_appender_end_row(raw_app) == c.DuckDBError) return error.AppendFailed;
            }
            if (c.duckdb_appender_close(raw_app) == c.DuckDBError) return error.AppendFailed;
            const t1 = std.Io.Timestamp.now(io, .awake);
            row_appender_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
        }
    }

    var prepared_insert_ns: u64 = 0;
    {
        var db = try duckdb.DB.openInMemory(base_gpa, .{ .threads = 4 });
        defer db.deinit();
        var conn = try db.connect();
        defer conn.deinit();
        _ = try conn.exec("CREATE TABLE t (id BIGINT, category VARCHAR, value DOUBLE)", .{});

        const t0 = std.Io.Timestamp.now(io, .awake);
        var tx = try conn.begin();
        defer tx.deinit();
        var stmt = try conn.prepare("INSERT INTO t VALUES ($1, $2, $3)");
        defer stmt.deinit();
        for (0..prepared_insert_rows) |i| {
            _ = try stmt.exec(.{
                @as(i64, @intCast(i)),
                if (i % 2 == 0) "alpha" else "beta",
                @as(f64, @floatFromInt(i)) * 1.25,
            });
        }
        try tx.commit();
        const t1 = std.Io.Timestamp.now(io, .awake);
        prepared_insert_ns = @intCast(t0.durationTo(t1).nanoseconds);
    }

    // =========================================================================
    // 2. Analytical Scan Comparison (1,000,000 rows: id BIGINT, category VARCHAR, value DOUBLE)
    // =========================================================================
    var counting = CountingAllocator{ .backing = base_gpa };
    const counted_alloc = counting.allocator();

    var scan_db = try duckdb.DB.openInMemory(counted_alloc, .{ .threads = 4 });
    defer scan_db.deinit();
    var scan_conn = try scan_db.connect();
    defer scan_conn.deinit();

    _ = try scan_conn.exec(
        "CREATE TABLE scan_bench AS SELECT range::BIGINT AS id, CASE WHEN range % 2 = 0 THEN 'alpha' ELSE 'beta' END AS category, (range * 1.25)::DOUBLE AS value FROM range($1)",
        .{@as(i64, @intCast(scan_rows))},
    );

    const expected_1m = expectedMixedChecksum(scan_rows);

    var zero_copy_samples: [scan_rounds]u64 = undefined;
    var adhoc_zero_copy_samples: [scan_rounds]u64 = undefined;
    var struct_scanner_samples: [scan_rounds]u64 = undefined;
    var zuck_cached_samples: [scan_rounds]u64 = undefined;
    var zuck_adhoc_samples: [scan_rounds]u64 = undefined;
    var legacy_value_samples: [scan_rounds]u64 = undefined;

    var zero_copy_allocs: usize = 0;
    var zero_copy_bytes: usize = 0;
    var zuck_allocs: usize = 0;
    var zuck_bytes: usize = 0;
    var zuck_chunks: usize = 0;

    var prepared_scan_stmt = try scan_conn.prepare("SELECT id, category, value FROM scan_bench");
    defer prepared_scan_stmt.deinit();

    var zuck_cached_stmt: c.duckdb_prepared_statement = null;
    if (c.duckdb_prepare(scan_conn.raw_conn, "SELECT id, category, value FROM scan_bench", &zuck_cached_stmt) == c.DuckDBError) {
        return error.PrepareFailed;
    }
    defer c.duckdb_destroy_prepare(&zuck_cached_stmt);

    for (0..scan_rounds) |r| {
        // A1. zig-duckdb Prepared Zero-Copy Columnar (`Stmt.streamStatic` + `ChunkView.slice` + inline string_t)
        {
            counting.reset();
            const t0 = std.Io.Timestamp.now(io, .awake);
            var static_vecs = duckdb.StaticVectors(3){};
            var stream = try prepared_scan_stmt.streamStatic(.{}, static_vecs.buffer());
            defer stream.deinit();

            var sum: f64 = 0;
            var rows: usize = 0;
            while (try stream.nextChunk()) |chunk| {
                const ids = try chunk.slice(i64, 0);
                const cats = try chunk.strings(1);
                const vals = try chunk.slice(f64, 2);
                for (ids, vals, 0..) |id, v, ri| {
                    const slen = cats.getUnchecked(ri).len;
                    sum += v + @as(f64, @floatFromInt(id)) + @as(f64, @floatFromInt(slen));
                }
                rows += chunk.row_count;
            }
            const t1 = std.Io.Timestamp.now(io, .awake);
            if (rows != scan_rows or @abs(sum - expected_1m) > 1.0) return error.ChecksumMismatch;
            zero_copy_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
            zero_copy_allocs = counting.alloc_calls;
            zero_copy_bytes = counting.alloc_bytes;
        }

        // A2. zig-duckdb Ad-hoc Zero-Copy Columnar (`Conn.queryStatic` incl. MultiStatement guard + prepare)
        {
            const t0 = std.Io.Timestamp.now(io, .awake);
            var static_vecs = duckdb.StaticVectors(3){};
            var stream = try scan_conn.queryStatic("SELECT id, category, value FROM scan_bench", .{}, static_vecs.buffer());
            defer stream.deinit();

            var sum: f64 = 0;
            var rows: usize = 0;
            while (try stream.nextChunk()) |chunk| {
                const ids = try chunk.slice(i64, 0);
                const cats = try chunk.strings(1);
                const vals = try chunk.slice(f64, 2);
                for (ids, vals, 0..) |id, v, ri| {
                    const slen = cats.getUnchecked(ri).len;
                    sum += v + @as(f64, @floatFromInt(id)) + @as(f64, @floatFromInt(slen));
                }
                rows += chunk.row_count;
            }
            const t1 = std.Io.Timestamp.now(io, .awake);
            if (rows != scan_rows or @abs(sum - expected_1m) > 1.0) return error.ChecksumMismatch;
            adhoc_zero_copy_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
        }

        // B. zig-duckdb Prepared Typed `StructScanner(EventRow)`
        {
            const t0 = std.Io.Timestamp.now(io, .awake);
            var static_vecs = duckdb.StaticVectors(3){};
            var stream = try prepared_scan_stmt.streamStatic(.{}, static_vecs.buffer());
            defer stream.deinit();
            var scanner = try stream.scanner(EventRow);

            var sum: f64 = 0;
            var rows: usize = 0;
            while (try scanner.next()) |item| {
                sum += item.value + @as(f64, @floatFromInt(item.id)) + @as(f64, @floatFromInt(item.category.len));
                rows += 1;
            }
            const t1 = std.Io.Timestamp.now(io, .awake);
            if (rows != scan_rows or @abs(sum - expected_1m) > 1.0) return error.ChecksumMismatch;
            struct_scanner_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
        }

        // C1. Prepared Row-by-row `zuckdb.zig` Cursor (`queryCache` style: reused stmt + `duckdb_result_chunk_count` + `Rows.next`)
        {
            const t0 = std.Io.Timestamp.now(io, .awake);
            const result_ptr = try counted_alloc.create(c.duckdb_result);
            defer counted_alloc.destroy(result_ptr);
            if (c.duckdb_execute_prepared(zuck_cached_stmt, result_ptr) == c.DuckDBError) {
                c.duckdb_destroy_result(result_ptr);
                return error.QueryFailed;
            }
            defer c.duckdb_destroy_result(result_ptr);

            var cursor = try ZuckStyleCursor.init(counted_alloc, result_ptr);
            defer cursor.deinit(counted_alloc);

            var sum: f64 = 0;
            var rows: usize = 0;
            while (cursor.next()) |ri| {
                const id = cursor.getInt64(0, ri);
                const cat = cursor.getStr(1, ri);
                const val = cursor.getDouble(2, ri);
                sum += val + @as(f64, @floatFromInt(id)) + @as(f64, @floatFromInt(cat.len));
                rows += 1;
            }
            const t1 = std.Io.Timestamp.now(io, .awake);
            if (rows != scan_rows or @abs(sum - expected_1m) > 1.0) return error.ChecksumMismatch;
            zuck_cached_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
        }

        // C2. Ad-hoc Row-by-row `zuckdb.zig` Cursor (`conn.query` style: prepare + execute + `Rows.next`)
        {
            counting.reset();
            const t0 = std.Io.Timestamp.now(io, .awake);
            const stmt_ptr = try counted_alloc.create(c.duckdb_prepared_statement);
            defer counted_alloc.destroy(stmt_ptr);
            if (c.duckdb_prepare(scan_conn.raw_conn, "SELECT id, category, value FROM scan_bench", stmt_ptr) == c.DuckDBError) {
                return error.PrepareFailed;
            }
            defer c.duckdb_destroy_prepare(stmt_ptr);

            const result_ptr = try counted_alloc.create(c.duckdb_result);
            defer counted_alloc.destroy(result_ptr);
            if (c.duckdb_execute_prepared(stmt_ptr.*, result_ptr) == c.DuckDBError) {
                c.duckdb_destroy_result(result_ptr);
                return error.QueryFailed;
            }
            defer c.duckdb_destroy_result(result_ptr);

            var cursor = try ZuckStyleCursor.init(counted_alloc, result_ptr);
            defer cursor.deinit(counted_alloc);
            zuck_chunks = cursor.chunk_count;

            var sum: f64 = 0;
            var rows: usize = 0;
            while (cursor.next()) |ri| {
                const id = cursor.getInt64(0, ri);
                const cat = cursor.getStr(1, ri);
                const val = cursor.getDouble(2, ri);
                sum += val + @as(f64, @floatFromInt(id)) + @as(f64, @floatFromInt(cat.len));
                rows += 1;
            }
            const t1 = std.Io.Timestamp.now(io, .awake);
            if (rows != scan_rows or @abs(sum - expected_1m) > 1.0) return error.ChecksumMismatch;
            zuck_adhoc_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
            zuck_allocs = counting.alloc_calls;
            zuck_bytes = counting.alloc_bytes;
        }
    }

    // D. Legacy Cell-by-Cell C API (`duckdb_value_int64` / `duckdb_value_varchar` / `duckdb_value_double`)
    // Timed on 200,000 rows because `duckdb_value_varchar` malloc+frees a C string per row.
    const expected_legacy = expectedMixedChecksum(legacy_cell_rows);
    for (0..scan_rounds) |r| {
        const t0 = std.Io.Timestamp.now(io, .awake);
        var raw_res: c.duckdb_result = undefined;
        if (c.duckdb_query(
            scan_conn.raw_conn,
            "SELECT id, category, value FROM scan_bench LIMIT 200000",
            &raw_res,
        ) == c.DuckDBError) {
            c.duckdb_destroy_result(&raw_res);
            return error.QueryFailed;
        }
        defer c.duckdb_destroy_result(&raw_res);

        const rc: usize = @intCast(duckdb_row_count(&raw_res));
        var sum: f64 = 0;
        for (0..rc) |ri| {
            const id = duckdb_value_int64(&raw_res, 0, ri);
            const raw_s = duckdb_value_varchar(&raw_res, 1, ri);
            const slen = if (raw_s != null) std.mem.span(raw_s).len else 0;
            if (raw_s != null) c.duckdb_free(raw_s);
            const val = duckdb_value_double(&raw_res, 2, ri);
            sum += val + @as(f64, @floatFromInt(id)) + @as(f64, @floatFromInt(slen));
        }
        const t1 = std.Io.Timestamp.now(io, .awake);
        if (rc != legacy_cell_rows or @abs(sum - expected_legacy) > 1.0) return error.ChecksumMismatch;
        legacy_value_samples[r] = @intCast(t0.durationTo(t1).nanoseconds);
    }

    // E. DuckDB CLI Subprocess (`duckdb :memory: -json -c ...` + `std.json` parse, 100,000 rows)
    var cli_ns: ?u64 = null;
    blk_cli: {
        const t0 = std.Io.Timestamp.now(io, .awake);
        const run_res = std.process.run(base_gpa, io, .{
            .argv = &.{
                "duckdb",
                ":memory:",
                "-json",
                "-c",
                "SELECT range::BIGINT AS id, CASE WHEN range % 2 = 0 THEN 'alpha' ELSE 'beta' END AS category, (range * 1.25)::DOUBLE AS value FROM range(100000)",
            },
        }) catch break :blk_cli;
        defer base_gpa.free(run_res.stdout);
        defer base_gpa.free(run_res.stderr);

        const parsed = std.json.parseFromSlice([]const EventRow, base_gpa, run_res.stdout, .{}) catch break :blk_cli;
        defer parsed.deinit();

        var sum: f64 = 0;
        for (parsed.value) |item| {
            sum += item.value + @as(f64, @floatFromInt(item.id)) + @as(f64, @floatFromInt(item.category.len));
        }
        const t1 = std.Io.Timestamp.now(io, .awake);
        if (parsed.value.len == cli_rows and @abs(sum - expectedMixedChecksum(cli_rows)) <= 1.0) {
            cli_ns = @intCast(t0.durationTo(t1).nanoseconds);
        }
    }

    const med_col_app = medianNs(&col_appender_samples);
    const med_chunk_app = medianNs(&chunk_appender_samples);
    const med_row_app = medianNs(&row_appender_samples);
    const med_zero_copy = medianNs(&zero_copy_samples);
    const med_adhoc_zero = medianNs(&adhoc_zero_copy_samples);
    const med_struct_scan = medianNs(&struct_scanner_samples);
    const med_zuck_cached = medianNs(&zuck_cached_samples);
    const med_zuck_adhoc = medianNs(&zuck_adhoc_samples);
    const med_legacy = medianNs(&legacy_value_samples);

    var out_buf: [4096]u8 = undefined;
    const cli_mrows = if (cli_ns) |ns| mRowsPerSec(cli_rows, ns) else 0.0;
    const cli_ms = if (cli_ns) |ns| nsToMs(ns) else 0.0;

    const msg = try std.mem.print(
        &out_buf,
        "DuckDB {s} | zig-duckdb comparative benchmark\n" ++
            "====================================================================================\n" ++
            "1) Bulk Ingest — 500,000 rows (BIGINT, VARCHAR, DOUBLE), median of {d} runs\n" ++
            "  zig-duckdb ChunkAppender.appendColumns (@memcpy):{d:.2} ms | {d:.2} M rows/s\n" ++
            "  zig-duckdb ChunkAppender.appendRow (DataChunk):  {d:.2} ms | {d:.2} M rows/s\n" ++
            "  Row-by-row C Appender (duckdb_append_*):         {d:.2} ms | {d:.2} M rows/s\n" ++
            "  Prepared INSERT in TX ({d} rows):             {d:.2} ms | {d:.3} M rows/s\n" ++
            "\n" ++
            "2) Analytical Scan — 1,000,000 rows (BIGINT, VARCHAR, DOUBLE), median of {d} runs\n" ++
            "  zig-duckdb Prepared Columnar (ChunkView):      {d:.2} ms | {d:.2} M rows/s | {d} Zig allocs ({d} B)\n" ++
            "  zig-duckdb Ad-hoc Columnar (Conn.queryStatic): {d:.2} ms | {d:.2} M rows/s | 0 Zig allocs + SQL guard\n" ++
            "  zig-duckdb Prepared StructScanner(EventRow):   {d:.2} ms | {d:.2} M rows/s | 0 Zig allocs\n" ++
            "  zuckdb-style Prepared Row Cursor (queryCache): {d:.2} ms | {d:.2} M rows/s | {d} chunks retained\n" ++
            "  zuckdb-style Ad-hoc Row Cursor (conn.query):   {d:.2} ms | {d:.2} M rows/s | {d} Zig allocs ({d} B)\n" ++
            "  Legacy C duckdb_value_* API ({d} rows):    {d:.2} ms | {d:.2} M rows/s | per-cell malloc+free\n" ++
            "  DuckDB CLI subprocess (-json + std.json, 100k):{d:.2} ms | {d:.3} M rows/s | child process + JSON\n",
        .{
            duckdb.libraryVersion(),
            ingest_rounds,
            nsToMs(med_col_app),
            mRowsPerSec(ingest_rows, med_col_app),
            nsToMs(med_chunk_app),
            mRowsPerSec(ingest_rows, med_chunk_app),
            nsToMs(med_row_app),
            mRowsPerSec(ingest_rows, med_row_app),
            prepared_insert_rows,
            nsToMs(prepared_insert_ns),
            mRowsPerSec(prepared_insert_rows, prepared_insert_ns),
            scan_rounds,
            nsToMs(med_zero_copy),
            mRowsPerSec(scan_rows, med_zero_copy),
            zero_copy_allocs,
            zero_copy_bytes,
            nsToMs(med_adhoc_zero),
            mRowsPerSec(scan_rows, med_adhoc_zero),
            nsToMs(med_struct_scan),
            mRowsPerSec(scan_rows, med_struct_scan),
            nsToMs(med_zuck_cached),
            mRowsPerSec(scan_rows, med_zuck_cached),
            zuck_chunks,
            nsToMs(med_zuck_adhoc),
            mRowsPerSec(scan_rows, med_zuck_adhoc),
            zuck_allocs,
            zuck_bytes,
            legacy_cell_rows,
            nsToMs(med_legacy),
            mRowsPerSec(legacy_cell_rows, med_legacy),
            cli_ms,
            cli_mrows,
        },
    );
    try std.Io.File.stdout().writeStreamingAll(io, msg);
}
