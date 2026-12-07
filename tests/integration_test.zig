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

    // 3. Zero-alloc Conn.scalar and Conn.row helpers
    const total = (try conn.scalar(i64, "SELECT sum(range)::BIGINT FROM range($1)", .{@as(i64, 101)})).?;
    try testing.expectEqual(@as(i64, 5050), total);
    try testing.expect((try conn.scalar(i64, "SELECT 1::BIGINT WHERE false", .{})) == null);

    const Summary = struct { cnt: i64, max_d: duckdb.Date };
    const summary = (try conn.row(Summary, "SELECT 42::BIGINT AS cnt, DATE '2026-12-07' AS max_d", .{})).?;
    try testing.expectEqual(@as(i64, 42), summary.cnt);
    try testing.expectEqual(try duckdb.Date.fromYmd(2026, 12, 7), summary.max_d);

    try testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
}

test "Parquet/Iceberg TIMESTAMP_S/MS/NS, StringColumnView, temporal slices, and case-insensitive STRUCT" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    var res = try conn.query(
        \\SELECT
        \\  TIMESTAMP_S '2026-12-07 10:20:30' AS ts_s,
        \\  TIMESTAMP_MS '2026-12-07 10:20:30.123' AS ts_ms,
        \\  TIMESTAMP_NS '2026-12-07 10:20:30.123456789' AS ts_ns,
        \\  DATE '2026-12-07' AS d,
        \\  TIME '10:20:30.500000' AS tm,
        \\  CASE WHEN range % 2 = 0 THEN 'short' ELSE 'longer-than-twelve-bytes' END AS label,
        \\  {'ServiceName': 'billing-api', 'ReplicaCount': 3} AS svc
        \\FROM range(4)
    ,
        .{},
    );
    defer res.deinit();

    const chunk = (try res.nextChunk()).?;
    try testing.expectEqual(@as(usize, 4), chunk.row_count);

    // Sub-second / nanosecond timestamps all decode cleanly into microsecond `duckdb.Timestamp`.
    const ts_s = try chunk.get(duckdb.Timestamp, 0, 0);
    const ts_ms = try chunk.get(duckdb.Timestamp, 1, 0);
    const ts_ns = try chunk.get(duckdb.Timestamp, 2, 0);
    try testing.expectEqual(ts_s.micros + 123_000, ts_ms.micros);
    try testing.expectEqual(ts_s.micros + 123_456, ts_ns.micros);

    // Direct zero-copy temporal slices (`Date`, `Time`) + `StringColumnView`.
    const dates = try chunk.slice(duckdb.Date, 3);
    const times = try chunk.slice(duckdb.Time, 4);
    const labels = try chunk.strings(5);
    try testing.expectEqual(try duckdb.Date.fromYmd(2026, 12, 7), dates[0]);
    try testing.expectEqual(try duckdb.Time.fromHms(10, 20, 30, 500_000), times[0]);
    try testing.expectEqualStrings("short", try labels.get(0));
    try testing.expectEqualStrings("longer-than-twelve-bytes", labels.getUnchecked(1));

    // Case-insensitive STRUCT decoding (`ServiceName` -> `servicename`).
    const Svc = struct { servicename: []const u8, replicacount: i32 };
    const r0 = try chunk.row(0);
    const svc = try r0.get(Svc, 6);
    try testing.expectEqualStrings("billing-api", svc.servicename);
    try testing.expectEqual(@as(i32, 3), svc.replicacount);
}

test "ChunkAppender supports Time, Interval, all 4 Decimal widths, HUGEINT/UHUGEINT, TIMESTAMP_MS, and appendColumns" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    _ = try conn.exec(
        \\CREATE TABLE rich_ingest (
        \\  tm TIME,
        \\  iv INTERVAL,
        \\  d16 DECIMAL(4, 2),
        \\  d32 DECIMAL(9, 2),
        \\  d64 DECIMAL(18, 4),
        \\  d128 DECIMAL(38, 6),
        \\  hi HUGEINT,
        \\  uhi UHUGEINT,
        \\  ts_ms TIMESTAMP_MS
        \\)
    ,
        .{},
    );

    const tm_val = try duckdb.Time.fromHms(23, 59, 58, 999_999);
    const iv_val = duckdb.Interval{ .months = 1, .days = 5, .micros = 500_000 };
    const hi_val: i128 = -99_999_999_999_999_999_999_999;
    const uhi_val: u128 = 199_999_999_999_999_999_999_999;
    const ts_val = try duckdb.Timestamp.fromUnixMillis(1_764_590_400_789);

    {
        var app = try conn.appender(null, "rich_ingest");
        defer app.deinit();
        try app.appendRow(.{
            tm_val,
            iv_val,
            duckdb.Decimal{ .width = 4, .scale = 2, .unscaled = 1234 },
            duckdb.Decimal{ .width = 9, .scale = 2, .unscaled = -9876543 },
            duckdb.Decimal{ .width = 18, .scale = 4, .unscaled = 123456789 },
            duckdb.Decimal{ .width = 38, .scale = 6, .unscaled = 12345678901234567890123456 },
            hi_val,
            uhi_val,
            ts_val,
        });
        try app.close();
    }

    var res = try conn.query("SELECT * FROM rich_ingest", .{});
    defer res.deinit();
    const r = (try res.nextRow()).?;
    try testing.expectEqual(tm_val, try r.get(duckdb.Time, 0));
    try testing.expectEqual(iv_val, try r.get(duckdb.Interval, 1));
    try testing.expectEqual(@as(i128, 1234), (try r.get(duckdb.Decimal, 2)).unscaled);
    try testing.expectEqual(@as(i128, -9876543), (try r.get(duckdb.Decimal, 3)).unscaled);
    try testing.expectEqual(@as(i128, 123456789), (try r.get(duckdb.Decimal, 4)).unscaled);
    try testing.expectEqual(@as(i128, 12345678901234567890123456), (try r.get(duckdb.Decimal, 5)).unscaled);
    try testing.expectEqual(hi_val, try r.get(i128, 6));
    try testing.expectEqual(uhi_val, try r.get(u128, 7));
    try testing.expectEqual(ts_val, try r.get(duckdb.Timestamp, 8));

    // Bulk `@memcpy` `appendColumns` across 5,000 rows (>2 DataChunks)
    _ = try conn.exec("CREATE TABLE col_batch (id BIGINT, score DOUBLE, tag VARCHAR)", .{});
    const batch_n: usize = 5_000;
    const ids = try a.alloc(i64, batch_n);
    defer a.free(ids);
    const scores = try a.alloc(f64, batch_n);
    defer a.free(scores);
    const tags = try a.alloc([]const u8, batch_n);
    defer a.free(tags);

    for (0..batch_n) |i| {
        ids[i] = @intCast(i);
        scores[i] = @as(f64, @floatFromInt(i)) * 1.5;
        tags[i] = if (i % 2 == 0) "even" else "odd-column-slice";
    }

    {
        var batch_app = try conn.appender(null, "col_batch");
        defer batch_app.deinit();
        try batch_app.appendColumns(.{ ids, scores, tags });
        try batch_app.close();
    }

    const cnt = (try conn.scalar(i64, "SELECT count(*)::BIGINT FROM col_batch", .{})).?;
    const even_cnt = (try conn.scalar(i64, "SELECT count(*)::BIGINT FROM col_batch WHERE tag = 'even'", .{})).?;
    const sum_id = (try conn.scalar(i64, "SELECT sum(id)::BIGINT FROM col_batch", .{})).?;
    try testing.expectEqual(@as(i64, 5_000), cnt);
    try testing.expectEqual(@as(i64, 2_500), even_cnt);
    try testing.expectEqual(@as(i64, 12_497_500), sum_id);

    // Multi-byte UTF-8 <= 12 bytes delegates to DuckDB's UTF-8 path and roundtrips intact.
    {
        var utf8_app = try conn.appender(null, "col_batch");
        defer utf8_app.deinit();
        try utf8_app.appendRow(.{ @as(i64, 9999), @as(f64, 1.0), "Київ" });
        try utf8_app.close();
    }
    try testing.expectEqual(@as(i64, 1), (try conn.scalar(i64, "SELECT count(*)::BIGINT FROM col_batch WHERE tag = 'Київ'", .{})).?);
}

test "3-part appenderCatalog and DuckDB 2.0 queryAppender streaming upserts" {
    const a = testing.allocator;
    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    // 1. Attached catalog appender (`duckdb_appender_create_ext`)
    _ = try conn.exec("ATTACH ':memory:' AS aux_cat", .{});
    _ = try conn.exec("CREATE TABLE aux_cat.main.metrics (k VARCHAR, v BIGINT)", .{});
    {
        var cat_app = try conn.appenderCatalog("aux_cat", "main", "metrics");
        defer cat_app.deinit();
        try cat_app.appendRow(.{ "cpu", @as(i64, 87) });
        try cat_app.appendRow(.{ "mem", @as(i64, 64) });
        try cat_app.close();
    }
    try testing.expectEqual(@as(i64, 151), (try conn.scalar(i64, "SELECT sum(v)::BIGINT FROM aux_cat.main.metrics", .{})).?);

    // 2. DuckDB 2.0 `queryAppender` (`duckdb_appender_create_query`) streaming `ON CONFLICT DO UPDATE`
    _ = try conn.exec("CREATE TABLE kv_counters (id BIGINT PRIMARY KEY, label VARCHAR, total BIGINT)", .{});
    _ = try conn.exec("INSERT INTO kv_counters VALUES (1, 'init', 10), (2, 'init', 20)", .{});

    {
        var qapp = try conn.queryAppender(
            \\INSERT INTO kv_counters
            \\SELECT id, label, delta FROM incoming_batch
            \\ON CONFLICT (id) DO UPDATE SET
            \\  label = EXCLUDED.label,
            \\  total = kv_counters.total + EXCLUDED.total
        ,
            &.{ .bigint, .varchar, .bigint },
            .{
                .table_name = "incoming_batch",
                .column_names = &.{ "id", "label", "delta" },
            },
        );
        defer qapp.deinit();
        try qapp.appendRow(.{ @as(i64, 1), "updated-1", @as(i64, 5) });
        try qapp.appendRow(.{ @as(i64, 2), "updated-2", @as(i64, 30) });
        try qapp.appendRow(.{ @as(i64, 3), "inserted-3", @as(i64, 100) });
        try qapp.close();
    }

    try testing.expectEqual(@as(i64, 15), (try conn.scalar(i64, "SELECT total FROM kv_counters WHERE id = 1", .{})).?);
    try testing.expectEqual(@as(i64, 50), (try conn.scalar(i64, "SELECT total FROM kv_counters WHERE id = 2", .{})).?);
    try testing.expectEqual(@as(i64, 100), (try conn.scalar(i64, "SELECT total FROM kv_counters WHERE id = 3", .{})).?);
}

test "RAII Tx auto-rollback on error vs commit, sandboxed extension lock, and Vectorized Zig Scalar UDFs" {
    const a = testing.allocator;

    // Verify sandboxed DB also disables autoinstall_known_extensions and autoload_known_extensions.
    {
        var sb_db = try duckdb.DB.openInMemory(a, .{ .sandboxed = true });
        defer sb_db.deinit();
        var sb_conn = try sb_db.connect();
        defer sb_conn.deinit();

        try testing.expectEqual(false, (try sb_conn.scalar(bool, "SELECT current_setting('autoinstall_known_extensions')::BOOLEAN", .{})).?);
        try testing.expectEqual(false, (try sb_conn.scalar(bool, "SELECT current_setting('autoload_known_extensions')::BOOLEAN", .{})).?);
    }

    var db = try duckdb.DB.openInMemory(a, .{});
    defer db.deinit();
    var conn = try db.connect();
    defer conn.deinit();

    _ = try conn.exec("CREATE TABLE ledger (id INTEGER, amount BIGINT)", .{});

    // Uncommitted RAII `Tx` rolls back automatically in `deinit()`.
    {
        var tx = try conn.begin();
        defer tx.deinit();
        _ = try conn.exec("INSERT INTO ledger VALUES (1, 500)", .{});
    }
    try testing.expectEqual(@as(i64, 0), (try conn.scalar(i64, "SELECT count(*)::BIGINT FROM ledger", .{})).?);

    // Committed RAII `Tx` persists changes cleanly.
    {
        var tx = try conn.begin();
        defer tx.deinit();
        _ = try conn.exec("INSERT INTO ledger VALUES (1, 500), (2, 700)", .{});
        try tx.commit();
    }
    try testing.expectEqual(@as(i64, 1200), (try conn.scalar(i64, "SELECT sum(amount)::BIGINT FROM ledger", .{})).?);

    // Vectorized Zig Scalar UDFs:
    // 1) Pure numeric across >2,048 rows + automatic SQL NULL propagation
    const Fns = struct {
        fn affine(x: i64, scale: i64) i64 {
            return x * scale + 7;
        }
        fn coalesceBonus(maybe_x: ?i64) i64 {
            return (maybe_x orelse 100) + 1;
        }
        fn classifyTier(s: []const u8) []const u8 {
            return if (s.len > 5) "enterprise" else "core";
        }
        fn checkedReciprocal(x: i64) error{DivisionByZero}!i64 {
            if (x == 0) return error.DivisionByZero;
            return @divTrunc(1000, x);
        }
    };

    try conn.registerScalarFn("zig_affine", Fns.affine);
    try conn.registerScalarFn("zig_coalesce_bonus", Fns.coalesceBonus);
    try conn.registerScalarFn("zig_classify_tier", Fns.classifyTier);
    try conn.registerScalarFn("zig_checked_recip", Fns.checkedReciprocal);

    const udf_sum = (try conn.scalar(i64, "SELECT sum(zig_affine(range::BIGINT, 3))::BIGINT FROM range(3000)", .{})).?;
    try testing.expectEqual(@as(i64, 3 * (2999 * 3000 / 2) + 7 * 3000), udf_sum);

    // Standard NULL propagation yields SQL NULL when input is NULL
    const null_check = (try conn.scalar(?i64, "SELECT zig_affine(NULL::BIGINT, 3)", .{})).?;
    try testing.expect(null_check == null);

    // Optional `?i64` UDF parameter receives `null` via special NULL handling
    try testing.expectEqual(@as(i64, 101), (try conn.scalar(i64, "SELECT zig_coalesce_bonus(NULL::BIGINT)", .{})).?);
    try testing.expectEqual(@as(i64, 43), (try conn.scalar(i64, "SELECT zig_coalesce_bonus(42::BIGINT)", .{})).?);

    // String input/output UDF
    var tier_res = try conn.query("SELECT zig_classify_tier('api'), zig_classify_tier('platform-core')", .{});
    defer tier_res.deinit();
    const tier_row = (try tier_res.nextRow()).?;
    try testing.expectEqualStrings("core", try tier_row.get([]const u8, 0));
    try testing.expectEqualStrings("enterprise", try tier_row.get([]const u8, 1));

    // Error-returning Zig UDF surfaces `@errorName(err)` cleanly as a DuckDB execution error
    var udf_diag: ?duckdb.Diagnostic = null;
    defer if (udf_diag) |*d| d.deinit(a);
    try testing.expectError(
        duckdb.Error.ExecuteFailed,
        conn.queryDiag("SELECT zig_checked_recip(0::BIGINT)", .{}, &udf_diag),
    );
    try testing.expect(udf_diag != null);
    try testing.expect(std.mem.indexOf(u8, udf_diag.?.message, "DivisionByZero") != null);
}
