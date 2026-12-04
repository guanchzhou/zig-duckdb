const std = @import("std");
const testing = std.testing;
const duckdb = @import("duckdb");

test "runtime library version is DuckDB 2.x+" {
    const ver = duckdb.libraryVersion();
    try testing.expect(std.mem.startsWith(u8, ver, "v2."));
    try duckdb.ensureDuckDbV2Runtime();
}

test "streaming columnar scan with StaticVectors and early-exit leak safety" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{ .threads = 2, .memory_limit = "256MB" });
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    // Multi-chunk streaming scan (10,000 rows = 5 DataChunks of 2048 rows).
    var static_vecs = duckdb.StaticVectors(2){};
    var stream = try conn.queryWithVectors(
        "SELECT range::BIGINT AS id, (range * 2)::DOUBLE AS val FROM range(10000)",
        .{},
        static_vecs.slice(2).?,
    );
    defer stream.deinit();

    var total_rows: usize = 0;
    var sum_ids: i64 = 0;
    while (try stream.nextChunk()) |chunk| {
        const ids = try chunk.slice(i64, 0);
        const vals = try chunk.slice(f64, 1);
        for (ids, vals) |id, v| {
            sum_ids += id;
            try testing.expectEqual(@as(f64, @floatFromInt(id * 2)), v);
        }
        total_rows += chunk.row_count;
    }
    try testing.expectEqual(@as(usize, 10000), total_rows);
    try testing.expectEqual(@as(i64, 49995000), sum_ids);

    // Early break after row 1 must cleanly destroy `active_chunk` without leaking!
    var early_stream = try conn.query("SELECT range::BIGINT AS id FROM range(5000)", .{});
    defer early_stream.deinit();
    const first_row = (try early_stream.nextRow()).?;
    try testing.expectEqual(@as(i64, 0), try first_row.get(i64, 0));
}

test "prepared parameter binding, inline vs heap strings, NULLs, UUID, Decimal, and RowView.scan" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    try conn.execScript(
        \\CREATE TYPE env_t AS ENUM ('dev', 'staging', 'prod');
        \\CREATE TABLE services (
        \\  id UUID,
        \\  name VARCHAR,
        \\  description VARCHAR,
        \\  env env_t,
        \\  cost DECIMAL(10, 2),
        \\  replicas INTEGER
        \\);
    );

    const id1 = duckdb.Uuid{
        .bytes = .{ 0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00 },
    };

    // Short string (<=12 bytes, inlined) + long string (>12 bytes, heap pointer) + NULLable column.
    _ = try conn.exec(
        "INSERT INTO services VALUES ($1, $2, $3, 'prod', $4, $5)",
        .{
            id1,
            "gateway",
            "envoy-gateway-public-ingress-controller",
            duckdb.Decimal{ .width = 10, .scale = 2, .unscaled = 12345 },
            @as(?i32, null),
        },
    );

    const ServiceRow = struct {
        id: duckdb.Uuid,
        name: []const u8,
        description: []const u8,
        env: []const u8,
        cost: duckdb.Decimal,
        replicas: ?i32,
    };

    var res = try conn.query("SELECT id, name, description, env, cost, replicas FROM services WHERE name = $1", .{"gateway"});
    defer res.deinit();

    const row = (try res.nextRow()).?;
    const decoded = try row.scan(ServiceRow);

    try testing.expectEqualSlices(u8, &id1.bytes, &decoded.id.bytes);
    try testing.expectEqualStrings("gateway", decoded.name);
    try testing.expectEqualStrings("envoy-gateway-public-ingress-controller", decoded.description);
    try testing.expectEqualStrings("prod", decoded.env);
    try testing.expectEqual(@as(i128, 12345), decoded.cost.unscaled);
    try testing.expectApproxEqAbs(@as(f64, 123.45), decoded.cost.toFloat64(), 1e-9);
    try testing.expect(decoded.replicas == null);
    try testing.expect((try res.nextRow()) == null);
}

test "nested composite types: STRUCT, LIST, fixed-size ARRAY, and MAP" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    var res = try conn.query(
        \\SELECT
        \\  {'ns': 'kube-system', 'pods': 14} AS meta,
        \\  [10, 20, 30] AS ports,
        \\  [1.5, 2.5]::DOUBLE[2] AS coords,
        \\  MAP {'team': 'cloud-core', 'tier': 'critical'} AS labels
    ,
        .{},
    );
    defer res.deinit();

    const row = (try res.nextRow()).?;

    // Comptime Zig struct directly from DuckDB STRUCT!
    const Meta = struct { ns: []const u8, pods: i32 };
    const meta = try row.get(Meta, 0);
    try testing.expectEqualStrings("kube-system", meta.ns);
    try testing.expectEqual(@as(i32, 14), meta.pods);

    // LIST<INTEGER>
    const ports = try row.get(duckdb.ListSlice, 1);
    try testing.expectEqual(@as(usize, 3), ports.len);
    try testing.expectEqual(@as(i32, 10), try ports.get(i32, 0));
    try testing.expectEqual(@as(i32, 30), try ports.get(i32, 2));

    // Fixed-size DOUBLE[2] ARRAY
    const coords = try row.get(duckdb.ArraySlice, 2);
    try testing.expectEqual(@as(usize, 2), coords.len);
    try testing.expectApproxEqAbs(@as(f64, 1.5), try coords.get(f64, 0), 1e-9);
    try testing.expectApproxEqAbs(@as(f64, 2.5), try coords.get(f64, 1), 1e-9);

    // MAP<VARCHAR, VARCHAR>
    const labels = try row.get(duckdb.MapSlice, 3);
    try testing.expectEqual(@as(usize, 2), labels.len);
    try testing.expectEqualStrings("team", try labels.key([]const u8, 0));
    try testing.expectEqualStrings("cloud-core", try labels.value([]const u8, 0));
    try testing.expectEqualStrings("tier", try labels.key([]const u8, 1));
    try testing.expectEqualStrings("critical", try labels.value([]const u8, 1));
}

test "vectorized ChunkAppender ingests >2048 rows across multiple DataChunks with NULLs" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    _ = try conn.exec("CREATE TABLE events (id BIGINT, tag VARCHAR, latency DOUBLE)", .{});

    var app = try conn.appender(null, "events");
    defer app.deinit();

    const total: usize = 5000;
    for (0..total) |i| {
        const maybe_latency: ?f64 = if (i % 10 == 0) null else @as(f64, @floatFromInt(i)) * 0.5;
        const tag: []const u8 = if (i % 2 == 0) "ok" else "long-tag-exceeding-twelve-bytes";
        try app.appendRow(.{ @as(i64, @intCast(i)), tag, maybe_latency });
    }
    try app.close();

    var res = try conn.query(
        "SELECT count(*)::BIGINT, count(latency)::BIGINT, sum(id)::BIGINT FROM events",
        .{},
    );
    defer res.deinit();

    const row = (try res.nextRow()).?;
    try testing.expectEqual(@as(i64, 5000), try row.get(i64, 0));
    try testing.expectEqual(@as(i64, 4500), try row.get(i64, 1));
    try testing.expectEqual(@as(i64, 12497500), try row.get(i64, 2));
}

test "security: multi-statement SQL injection is rejected in prepare/query/exec" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    _ = try conn.exec("CREATE TABLE audit_log (entry VARCHAR)", .{});

    var diag: ?duckdb.Diagnostic = null;
    defer if (diag) |*d| d.deinit(a);

    try testing.expectError(
        duckdb.Error.MultiStatementRejected,
        conn.queryDiag("SELECT 1; DROP TABLE audit_log;", .{}, &diag),
    );
    try testing.expect(diag != null);
    try testing.expectEqual(duckdb.ErrorKind.invalid_input, diag.?.kind);

    // Embedded NUL byte is rejected before reaching C APIs.
    try testing.expectError(
        duckdb.Error.NulByteInInput,
        conn.query("SELECT 1\x00; DROP TABLE audit_log;", .{}),
    );

    // Table is untouched.
    var check = try conn.query("SELECT count(*)::BIGINT FROM audit_log", .{});
    defer check.deinit();
    try testing.expectEqual(@as(i64, 0), try (try check.nextRow()).?.get(i64, 0));
}

test "security: sandboxed DB blocks filesystem access and blocks SET unlock attempts" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{ .sandboxed = true, .memory_limit = "128MB" });
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    // Pure in-memory SQL works normally.
    var ok_res = try conn.query("SELECT 21 * 2 AS answer", .{});
    defer ok_res.deinit();
    try testing.expectEqual(@as(i32, 42), try (try ok_res.nextRow()).?.get(i32, 0));

    // External file read is blocked with a permission diagnostic.
    var fs_diag: ?duckdb.Diagnostic = null;
    defer if (fs_diag) |*d| d.deinit(a);
    try testing.expectError(
        duckdb.Error.PrepareFailed,
        conn.queryDiag("SELECT * FROM read_csv_auto('/etc/hosts')", .{}, &fs_diag),
    );
    try testing.expect(fs_diag != null);

    // Attempting to re-enable external_access from SQL is refused because lock_configuration = true!
    try testing.expectError(
        duckdb.Error.ExecuteFailed,
        conn.exec("SET enable_external_access = true", .{}),
    );
}

test "temporal types, HUGEINT/UHUGEINT, BLOB, and Conn.interrupt safety" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    _ = try conn.exec(
        "CREATE TABLE temporal_blob (d DATE, t TIME, ts TIMESTAMP, iv INTERVAL, hi HUGEINT, uhi UHUGEINT, payload BLOB)",
        .{},
    );

    const d_in = duckdb.Date{ .days = 20_423 };
    const t_in = duckdb.Time{ .micros = 45_123_456 };
    const ts_in = duckdb.Timestamp{ .micros = 1_764_590_400_000_000 };
    const iv_in = duckdb.Interval{ .months = 2, .days = 15, .micros = 3_600_000_000 };
    const hi_in: i128 = -170_141_183_460_469_231_731_687_303_715;
    const uhi_in: u128 = 340_282_366_920_938_463_463_374_607_431;
    const raw_bytes = "\x00\xff\x10zig-duckdb\x00binary";

    _ = try conn.exec(
        "INSERT INTO temporal_blob VALUES ($1, $2, $3, $4, $5, $6, $7)",
        .{ d_in, t_in, ts_in, iv_in, hi_in, uhi_in, duckdb.Blob{ .bytes = raw_bytes } },
    );

    var res = try conn.query("SELECT d, t, ts, iv, hi, uhi, payload FROM temporal_blob", .{});
    defer res.deinit();

    const row = (try res.nextRow()).?;
    try testing.expectEqual(d_in, try row.get(duckdb.Date, 0));
    try testing.expectEqual(t_in, try row.get(duckdb.Time, 1));
    try testing.expectEqual(ts_in, try row.get(duckdb.Timestamp, 2));
    try testing.expectEqual(iv_in, try row.get(duckdb.Interval, 3));
    try testing.expectEqual(hi_in, try row.get(i128, 4));
    try testing.expectEqual(uhi_in, try row.get(u128, 5));
    try testing.expectEqualSlices(u8, raw_bytes, try row.get([]const u8, 6));

    // Calling interrupt() when idle is a safe no-op and subsequent queries still execute cleanly.
    conn.interrupt();
    var after = try conn.query("SELECT 7::INTEGER", .{});
    defer after.deinit();
    try testing.expectEqual(@as(i32, 7), try (try after.nextRow()).?.get(i32, 0));
}

test "queryStatic + StaticVectors + StructScanner run with zero Zig heap allocations" {
    var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 0 });
    const zero_alloc = failing.allocator();

    var db = try duckdb.DB.openInMemory(zero_alloc, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    // 1. Zero-alloc columnar slice scan across 5,000 rows (3 chunks)
    var static_cols = duckdb.StaticVectors(2){};
    var res = try conn.queryStatic(
        "SELECT range::BIGINT AS id, (range * 2.5)::DOUBLE AS val FROM range($1)",
        .{@as(i64, 5_000)},
        static_cols.buffer(),
    );
    defer res.deinit();

    var count: usize = 0;
    while (try res.nextChunk()) |chunk| {
        const ids = try chunk.slice(i64, 0);
        const vals = try chunk.slice(f64, 1);
        try testing.expectEqual(ids.len, vals.len);
        count += chunk.row_count;
    }
    try testing.expectEqual(@as(usize, 5_000), count);

    // 2. Pre-resolved StructScanner with reversed struct field order & early break
    const Reversed = struct {
        val: f64,
        id: i64,
    };
    var res2 = try conn.queryStatic(
        "SELECT range::BIGINT AS id, (range * 2.5)::DOUBLE AS val FROM range(5000)",
        .{},
        static_cols.buffer(),
    );
    defer res2.deinit();

    var scanner = try res2.scanner(Reversed);
    const first = (try scanner.next()).?;
    try testing.expectEqual(@as(i64, 0), first.id);
    try testing.expectApproxEqAbs(@as(f64, 0.0), first.val, 1e-9);
    const second = (try scanner.next()).?;
    try testing.expectEqual(@as(i64, 1), second.id);
    try testing.expectApproxEqAbs(@as(f64, 2.5), second.val, 1e-9);
    try testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
}
