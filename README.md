# zig-duckdb

Fast, security-hardened Zig driver for **DuckDB 2.0+**, built for **Zig 0.17+** (and tested continuously against Zig `master`).

Unlike OLTP-shaped wrappers or legacy 1.x bindings, `zig-duckdb` is designed directly around DuckDB 2.0's columnar vector engine and non-deprecated streaming C API.

## Highlights

- **DuckDB 2.0+ only, zero ABI drift:** translates `duckdb.h` directly from your installed DuckDB 2.0+ (or fetches the official SHA-256-pinned DuckDB 2.0.1 shared library release archive when `-Dsystem_libduckdb=false`) and enforces a runtime `v2.x` version check on `DB.open`.
- **True streaming execution:** `duckdb_pending_prepared` -> `duckdb_execute_pending` -> `duckdb_fetch_chunk`. Constant memory footprint over multi-GB Parquet/JSON scans, with immediate first-chunk latency and clean early-break `deinit()`.
- **Zero-copy columnar `ChunkView` + Comptime struct projection:**
  - Read raw typed column buffers (`try chunk.slice(i64, 0)`) and 64-bit validity bitmasks directly for SIMD/vectorized loops.
  - Zero-alloc stack vector state via `StaticVectors(N)`.
  - Zero-copy `duckdb_string_t` decoding (<=12-byte strings read inline without a pointer chase).
  - Ergonomic `RowView.scan(MyStruct)` comptime struct & nested `STRUCT` projection.
- **Full composite types:** `STRUCT`, `LIST`, fixed-size `ARRAY`, `MAP`, `DECIMAL`, `ENUM`, `UUID`, `TIMESTAMP_TZ`, `DATE`, `TIME`, `INTERVAL`, and `BLOB`.
- **Vectorized `ChunkAppender`:** fills 2,048-row `duckdb_data_chunk` column buffers in memory and flushes via `duckdb_append_data_chunk`.
- **Security by design:**
  - Single-statement prepared execution (`Stmt.prepare`, `Conn.query`, `Conn.exec`) rejects stacked multi-statement SQL (`SELECT 1; DROP TABLE ...` -> `error.MultiStatementRejected`). Multi-statement DDL uses `Conn.execScript` explicitly.
  - One-field `.sandboxed = true` preset on `DB.open` disables external filesystem/network access, disables unsigned/community extensions, and sets `lock_configuration = true` so untrusted SQL cannot run `SET enable_external_access = true`.
  - Rejects embedded NUL bytes (`error.NulByteInInput`) before any C string boundary.
  - Deterministic RAII on every `duckdb_config`, `duckdb_data_chunk`, `duckdb_logical_type`, `duckdb_pending_result`, `duckdb_result`, and `duckdb_appender`, verified leak-free under `std.testing.allocator`.

## Requirements

- **Zig:** `0.17.0` or newer (`0.17.1` and `master` tested)
- **DuckDB:** `2.0.0` or newer (`brew install duckdb` on macOS, or `-Dsystem_libduckdb=false` to fetch the pinned `v2.0.1` `libduckdb` archive)

## Installation

```sh
zig fetch --save git+https://github.com/guanchzhou/zig-duckdb#v0.1.0
```

In your `build.zig`:

```zig
const zig_duckdb = b.dependency("zig_duckdb", .{
    .target = target,
    .optimize = optimize,
    // Set false on CI or machines without system libduckdb 2.0+ installed:
    // .system_libduckdb = false,
});
exe.root_module.addImport("duckdb", zig_duckdb.module("duckdb"));
```

## Quick Start

### 1. Zero-copy columnar streaming scan

```zig
const std = @import("std");
const duckdb = @import("duckdb");

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;

    var db = try duckdb.DB.openInMemory(gpa, .{
        .threads = 4,
        .memory_limit = "1GB",
    });
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    var static_vecs = duckdb.StaticVectors(2){};
    var stream = try conn.queryWithVectors(
        "SELECT range::BIGINT AS id, (range * 1.5)::DOUBLE AS score FROM range($1)",
        .{@as(i64, 100_000)},
        static_vecs.slice(2).?,
    );
    defer stream.deinit();

    var total: f64 = 0;
    while (try stream.nextChunk()) |chunk| {
        const ids = try chunk.slice(i64, 0);
        const scores = try chunk.slice(f64, 1);
        for (ids, scores) |id, s| {
            total += s + @as(f64, @floatFromInt(id));
        }
    }
}
```

### 2. Comptime struct & nested `STRUCT` / `LIST` / `MAP` decoding

```zig
const ServiceMetric = struct {
    name: []const u8,
    meta: struct {
        ns: []const u8,
        replicas: i32,
    },
};

var res = try conn.query(
    "SELECT 'gateway' AS name, {'ns': 'prod', 'replicas': 3} AS meta",
    .{},
);
defer res.deinit();

if (try res.nextRow()) |row| {
    const item = try row.scan(ServiceMetric);
    // item.name == "gateway", item.meta.ns == "prod", item.meta.replicas == 3
    _ = item;
}
```

### 3. Sandboxed execution for untrusted SQL

```zig
var db = try duckdb.DB.openInMemory(gpa, .{
    .sandboxed = true,
    .memory_limit = "256MB",
    .max_temp_directory_size = "512MB",
});
defer db.deinit();
```

### 4. Vectorized bulk ingestion (`ChunkAppender`)

```zig
var app = try conn.appender(null, "events");
defer app.deinit();

for (0..100_000) |i| {
    try app.appendRow(.{ @as(i64, @intCast(i)), "ok", @as(?f64, 1.25) });
}
try app.close();
```

## Development & Benchmarks

```sh
zig build test
zig build -Doptimize=ReleaseFast bench
zig build fmt
zig build docs
```

## License

MIT License — Copyright (c) 2026 Andrey Maltsev.
