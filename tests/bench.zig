const std = @import("std");
const duckdb = @import("duckdb");

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;

    var db = try duckdb.DB.openInMemory(allocator, .{ .threads = 4 });
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    _ = try conn.exec("CREATE TABLE bench (id BIGINT, category VARCHAR, value DOUBLE)", .{});

    const rows_to_append: usize = 500_000;
    const t0 = std.Io.Timestamp.now(io, .awake);
    {
        var app = try conn.appender(null, "bench");
        defer app.deinit();
        for (0..rows_to_append) |i| {
            try app.appendRow(.{
                @as(i64, @intCast(i)),
                if (i % 2 == 0) "alpha" else "beta",
                @as(f64, @floatFromInt(i)) * 1.25,
            });
        }
        try app.close();
    }
    const t1 = std.Io.Timestamp.now(io, .awake);

    var static_vecs = duckdb.StaticVectors(2){};
    var stream = try conn.queryWithVectors(
        "SELECT id, value FROM bench",
        .{},
        static_vecs.slice(2).?,
    );
    defer stream.deinit();

    var scanned_rows: usize = 0;
    var checksum: f64 = 0;
    while (try stream.nextChunk()) |chunk| {
        const ids = try chunk.slice(i64, 0);
        const vals = try chunk.slice(f64, 1);
        for (ids, vals) |id, v| {
            checksum += v + @as(f64, @floatFromInt(id));
        }
        scanned_rows += chunk.row_count;
    }
    const t2 = std.Io.Timestamp.now(io, .awake);

    const append_ns: u64 = @intCast(t0.durationTo(t1).nanoseconds);
    const scan_ns: u64 = @intCast(t1.durationTo(t2).nanoseconds);
    const append_ms = @as(f64, @floatFromInt(append_ns)) / 1_000_000.0;
    const scan_ms = @as(f64, @floatFromInt(scan_ns)) / 1_000_000.0;

    var buf: [512]u8 = undefined;
    const msg = try std.mem.print(
        &buf,
        "DuckDB {s} | zig-duckdb bench ({d} rows)\n" ++
            "  ChunkAppender ingest: {d:.2} ms ({d:.2} M rows/s)\n" ++
            "  Zero-copy ChunkView scan: {d:.2} ms ({d:.2} M rows/s) [checksum={d:.1}]\n",
        .{
            duckdb.libraryVersion(),
            scanned_rows,
            append_ms,
            (@as(f64, @floatFromInt(rows_to_append)) / (append_ms / 1000.0)) / 1_000_000.0,
            scan_ms,
            (@as(f64, @floatFromInt(scanned_rows)) / (scan_ms / 1000.0)) / 1_000_000.0,
            checksum,
        },
    );
    try std.Io.File.stdout().writeStreamingAll(io, msg);
}
