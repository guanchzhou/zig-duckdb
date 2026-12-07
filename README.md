# zig-duckdb

[![CI](https://github.com/guanchzhou/zig-duckdb/actions/workflows/ci.yml/badge.svg)](https://github.com/guanchzhou/zig-duckdb/actions/workflows/ci.yml)
[![Security](https://github.com/guanchzhou/zig-duckdb/actions/workflows/security.yml/badge.svg)](https://github.com/guanchzhou/zig-duckdb/actions/workflows/security.yml)
[![Release](https://img.shields.io/github/v/release/guanchzhou/zig-duckdb)](https://github.com/guanchzhou/zig-duckdb/releases)
[![Zig](https://img.shields.io/badge/zig-0.17.1%20%2B%20master-f7a41d?logo=zig)](https://ziglang.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-2.0%2B-fff000?logo=duckdb&logoColor=000)](https://duckdb.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Security-hardened, zero-copy columnar **DuckDB 2.0+** driver for **Zig 0.17+** (continuously tested against Zig `0.17.1` and `master`).

Most database drivers wrap analytical engines like OLTP row stores: copying cells one by one, calling deprecated DuckDB 0.x/1.x materialized result APIs, leaving configuration unlocked for SQL `SET` escapes, or compiling DuckDB's multi-million-line C++ amalgamation from source on every clean build. `zig-duckdb` is built directly around DuckDB 2.0's vectorized `DataChunk` engine, non-deprecated C API (`DUCKDB_API_ALLOW_DEPRECATED = 0`), zero-allocation hot paths, and defense-in-depth SQL sandboxing.

---

## Why `zig-duckdb`?

### 1. More Secure by Design

- **Immutable SQL sandboxing (`.sandboxed = true`):** One config flag disables host filesystem/HTTP/S3 access (`enable_external_access = false`), disables extension auto-install/auto-load (`autoinstall_known_extensions = false`, `autoload_known_extensions = false`), blocks unsigned and community extensions (`allow_unsigned_extensions = false`, `allow_community_extensions = false`), **and seals configuration with `lock_configuration = true`**. Wrappers that set `enable_external_access = false` without locking configuration leave runtime settings mutable; sealing with `lock_configuration = true` ensures untrusted SQL cannot re-enable access or alter settings via `SET`.
- **Stacked-query SQL injection rejection (`Error.MultiStatementRejected`):** `Stmt.prepare`, `Conn.query`, `Conn.queryStatic`, `Conn.scalar`, `Conn.row`, and `Conn.exec` inspect statement boundaries via `duckdb_extract_statements` and reject multi-statement strings (`SELECT 1; COPY secrets TO ...`) before execution. Intentional multi-statement DDL migrations use `Conn.execScript` explicitly.
- **Interior NUL-byte (`\x00`) boundary guard (`Error.NulByteInInput`):** Every SQL string, file path, table name, identifier, literal, UDF name, and config key/value passes through `StackZ`, rejecting embedded `\x00` bytes before crossing into C so `const char *` APIs never silently truncate predicates.
- **Comptime lifetime guard on convenience queries:** `Conn.scalar` and `Conn.row` reject borrowed slice return types (`[]const u8`) at compile time so callers can never return a dangling pointer into a destroyed `DataChunk`.
- **Runtime ABI & supply-chain verification:** `ensureDuckDbV2Runtime()` verifies `duckdb_library_version()` is `v2.x+` at `DB.open` time to prevent silent struct-ABI corruption if an older `libduckdb` 1.x appears on `LD_LIBRARY_PATH` / `DYLD_LIBRARY_PATH`. When `-Dsystem_libduckdb=false`, `build.zig.zon` fetches official prebuilt DuckDB `v2.0.1` archives pinned by cryptographic hash (with full SHA-256 digests recorded in `sbom.cdx.json`).

### 2. Faster — Zero-Copy Columnar Vectors & Zero Zig Heap Allocations

- **Direct `DataChunk` vector slices (`chunk.slice(T, col)` & `chunk.strings(col)`):** Exposes DuckDB's contiguous 2,048-row column buffers (`[]const i64`, `[]const f64`, `[]const Date`, `[]const Timestamp`, `StringColumnView`, etc.) and 64-bit validity bitmasks directly to Zig so LLVM auto-vectorizes (`NEON` / `AVX2`) over DuckDB memory with zero copies and zero per-row type switches.
- **Proven zero Zig heap allocations (`0 allocs, 0 B`):** `Conn.queryStatic`, `Stmt.streamStatic`, `Conn.scalar`, and `Conn.row` keep column descriptors, names, and vector views on the caller's stack via `StaticVectors(N).buffer()`, while `Stmt.bind` uses direct `duckdb_bind_varchar_length` without allocating temporary `duckdb_value` handles. Zero-allocation execution is enforced in `tests/integration_test.zig` using `std.testing.FailingAllocator` (`fail_index = 0`).
- **Inline `duckdb_string_t` read & write + `StructScanner(T)`:** Strings `<= 12` bytes are decoded and written directly inside DuckDB's 16-byte inline `duckdb_string_t` slot without heap indirection or per-row FFI calls. `stream.scanner(MyStruct)` resolves struct field names to column indices **once** per query rather than comparing column names per row.
- **`35.64 M rows/s` `ChunkAppender` + DuckDB 2.0 `queryAppender`:** `appendColumns` `@memcpy`s contiguous Zig slices straight into 2,048-row `DataChunk` buffers (**1.51x faster** than DuckDB's row-by-row C appender and **1,188x faster** than transactional `INSERT`s). `Conn.queryAppender` streams 2,048-row `DataChunk`s directly into `INSERT ... ON CONFLICT DO UPDATE` upserts or `MERGE INTO` without staging tables.
- **Comptime-typed vectorized Zig scalar UDFs (`Conn.registerScalarFn`):** Register native Zig functions directly on DuckDB's vectorized execution engine with automatic SQL `NULL` propagation, optional `?T` special `NULL` handling, and `!T` error propagation.

### 3. More Reliable in Production

- **Compile-time ban on deprecated C APIs (`DUCKDB_API_ALLOW_DEPRECATED = 0`):** `src/duckdb_c.h` compiles with `DUCKDB_API_ALLOW_DEPRECATED = 0`, stripping every deprecated DuckDB 0.x/1.x symbol (`duckdb_result_chunk_count`, `duckdb_result_get_chunk`, `duckdb_value_*`) at compile time.
- **RAII transactions (`Conn.begin` -> `Tx`):** `defer tx.deinit()` automatically issues `ROLLBACK` whenever an error returns before `tx.commit()`, preventing connections from being stranded in open or aborted transaction states.
- **Parquet / Arrow / Iceberg physical timestamp fidelity:** `VectorView.get(Timestamp, row)` and `ChunkAppender` transparently convert `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_NS`, `TIMESTAMP`, and `TIMESTAMPTZ`, alongside lossless `Decimal.formatBuf`, comptime `Date.fromYmd`/`toYmd`, `Time.fromHms`/`toHms`, and `Uuid.parse`.
- **Mid-stream failure & leak-free C lifetimes:** `StreamResult.nextChunk` checks `duckdb_result_error` whenever `duckdb_fetch_chunk` returns `NULL` so mid-stream I/O failures or `Conn.interrupt()` cancellations are never mistaken for clean EOF, and every DuckDB C handle is verified leak-free under `std.testing.allocator` in `Debug` and `ReleaseSafe`.

---

## Benchmarks & Library Comparison

![DuckDB v2.0.1 Throughput Comparison — zig-duckdb v0.2.0 vs Alternative Drivers](docs/assets/benchmark.svg)

Measured on Apple Silicon (macOS, 4 DuckDB worker threads), Zig `0.17.1` (`ReleaseFast`), against the same `libduckdb` `v2.0.1` binary and the same 3-column schema `(id BIGINT, category VARCHAR, value DOUBLE)` with end-to-end checksum verification across all implementations:

### Analytical Scan (`1,000,000` rows: `SELECT id, category, value`)

| Driver / Access Pattern | Median Latency | Throughput | vs `zig-duckdb` | Zig Heap Allocs | Result Consumption Model |
|---|---:|---:|---:|---:|---|
| **`zig-duckdb` Prepared `ChunkView` + `strings()`** | **8.27 ms** | **120.85 M rows/s** | **1.00x (fastest)** | **0 allocs (0 B)** | `duckdb_fetch_chunk` (1 active chunk) |
| **`zig-duckdb` Ad-hoc `Conn.queryStatic`** | **8.36 ms** | **119.69 M rows/s** | **1.01x** | **0 allocs (0 B)** | `duckdb_fetch_chunk` + multi-stmt guard |
| **`zig-duckdb` Typed `StructScanner(T)`** | **10.36 ms** | **96.55 M rows/s** | **1.25x** | **0 allocs (0 B)** | Pre-resolved comptime struct projection |
| `zuckdb.zig`-style Prepared `Rows` (`queryCache`) | 10.57 ms | 94.64 M rows/s | 1.28x slower | 4 allocs (318 B) | Deprecated `duckdb_result_chunk_count` (489 chunks retained) |
| `zuckdb.zig`-style Ad-hoc `conn.query` | 10.76 ms | 92.90 M rows/s | 1.30x slower | 5 allocs (326 B) | Deprecated `duckdb_result_get_chunk` row cursor |
| Legacy C `duckdb_value_*` API *(200K rows)* | 37.13 ms | 5.39 M rows/s | 22.4x slower | C `malloc`/`free` per string | Deprecated cell-by-cell value extraction |
| DuckDB CLI subprocess (`duckdb -json` + `std.json`, *100K rows*) | 75.88 ms | 1.32 M rows/s | 91.7x slower | Child process + JSON buffer | Pipe serialization + JSON parse |

### Bulk Ingest (`500,000` rows: `BIGINT`, `VARCHAR`, `DOUBLE`)

| Ingestion Method | Median Latency | Throughput | Relative Speed |
|---|---:|---:|---:|
| **`zig-duckdb` `ChunkAppender.appendColumns` (`@memcpy`)** | **14.03 ms** | **35.64 M rows/s** | **1,188x vs `INSERT` / 1.51x vs C Row Appender** |
| **`zig-duckdb` `ChunkAppender.appendRow` (`DataChunk`)** | **14.32 ms** | **34.92 M rows/s** | **1,164x vs `INSERT` / 1.48x vs C Row Appender** |
| Row-by-row C Appender (`duckdb_append_*` + `end_row`) | 21.25 ms | 23.53 M rows/s | 784x vs `INSERT` |
| Prepared `INSERT` loop inside `BEGIN ... COMMIT` *(20K rows)* | 666.29 ms | 0.030 M rows/s | 1.0x baseline |

Reproduce locally:

```sh
zig build -Doptimize=ReleaseFast bench
```

### Feature, Security & Reliability Matrix

| Capability | `zig-duckdb` (`v0.2.0`) | `karlseguin/zuckdb.zig` | Raw `libduckdb` C API | `duckdb -json` CLI |
|---|---|---|---|---|
| **Zig toolchain** | **Zig `0.17.1` + `0.18-dev` (`master`)** | Zig `0.16.0` | Manual `@cImport` | Any |
| **Target DuckDB version** | **DuckDB `2.0+` (runtime ABI verified)** | DuckDB `1.5.2` | Manual | CLI binary |
| **Clean build without system DuckDB** | **~1s (SHA-pinned prebuilt `v2.0.1` archive)** | ~10–20 min C++ amalgamation build | Manual | Requires host CLI |
| **Compiles with `DUCKDB_API_ALLOW_DEPRECATED = 0`** | **Yes (enforced in `src/duckdb_c.h`)** | No (`duckdb_result_chunk_count` / `get_chunk`) | Depends on caller | N/A |
| **Zero-copy columnar `[]const T` & `StringColumnView`** | **Yes (`ChunkView.slice` + `strings()`)** | No (row-by-row `Rows.next` only) | Manual pointer casts | No |
| **Zero-allocation query path (`0 B` heap)** | **Yes (`queryStatic`, `scalar`, `row`)** | No (heap `ArenaAllocator` + `stmt` + `result`) | Manual | No |
| **`@memcpy` slice batch & `queryAppender` upserts** | **Yes (`appendColumns`, `queryAppender`, `appenderCatalog`)** | Row-by-row `Appender` only | Manual | No |
| **Vectorized Zig scalar UDFs** | **Yes (`Conn.registerScalarFn`)** | No | ~80 lines of C callbacks | No |
| **Parquet `TIMESTAMP_S` / `MS` / `NS` + `STRUCT` / `MAP` / `ARRAY`** | **Yes (full scalar + nested tree)** | Partial (`List` / scalar / `Enum` read) | Manual | JSON lossy types |
| **Immutable sandbox (`lock_configuration = true`)** | **Yes (`.sandboxed = true` preset)** | Partial (`enable_external_access` only, unlocked) | Manual | `-safe` flag only |
| **Stacked multi-statement SQL injection guard** | **Yes (`Error.MultiStatementRejected`)** | No | No | No |
| **RAII `Tx` auto-rollback + `Conn.interrupt()`** | **Yes (`Conn.begin()`, `Conn.interrupt()`)** | Manual `begin`/`rollback`, no interrupt | Manual | `SIGKILL` child |

---

## Installation

Requires **Zig `0.17.0`+** and **DuckDB `2.0.0`+** (`brew install duckdb` on macOS, or pass `.system_libduckdb = false` to automatically fetch the pinned DuckDB `v2.0.1` library archive).

```sh
zig fetch --save git+https://github.com/guanchzhou/zig-duckdb#v0.2.0
```

In your `build.zig`:

```zig
const zig_duckdb = b.dependency("zig_duckdb", .{
    .target = target,
    .optimize = optimize,
    // Set false on CI or hosts without system libduckdb 2.0+ installed:
    // .system_libduckdb = false,
});
exe.root_module.addImport("duckdb", zig_duckdb.module("duckdb"));
```

---

## AWS & Cloud Lakehouse Examples (DuckDB 2.0)

DuckDB 2.0's core `aws`, `httpfs`, `iceberg`, and `postgres` extensions turn an embedded `zig-duckdb` connection into an in-process AWS analytics engine with zero external daemons and zero static credentials in code.

### 1. S3 Parquet Lake Scanning with AWS Credential Chain & EKS IRSA

Use DuckDB's Secrets Manager (`PROVIDER credential_chain`) to pick up IAM credentials automatically from EC2 Instance Profiles, ECS task roles, AWS SSO (`~/.aws/sso`), STS assumed roles, or **Amazon EKS IAM Roles for Service Accounts (IRSA)** — then stream predicate-pushed Parquet chunks directly into zero-copy Zig slices:

```zig
const std = @import("std");
const duckdb = @import("duckdb");

pub fn scanCloudTrailParquet(gpa: std.mem.Allocator, role_arn: []const u8, s3_glob: []const u8) !u64 {
    var db = try duckdb.DB.openInMemory(gpa, .{
        .threads = 8,
        .memory_limit = "2GB",
    });
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    try conn.execScript(
        \\INSTALL aws;
        \\LOAD aws;
        \\INSTALL httpfs;
        \\LOAD httpfs;
    );

    const quoted_role = try duckdb.quoteLiteral(gpa, role_arn);
    defer gpa.free(quoted_role);

    // EKS IRSA web_identity chain (or omit CHAIN to use the full AWS SDK default chain:
    // env -> config -> sts -> sso -> instance -> process)
    const secret_sql = try std.fmt.allocPrint(gpa,
        \\CREATE OR REPLACE SECRET eks_s3 (
        \\    TYPE s3,
        \\    PROVIDER credential_chain,
        \\    CHAIN 'web_identity',
        \\    ASSUME_ROLE_ARN {s},
        \\    WEB_IDENTITY_TOKEN_FILE '/var/run/secrets/eks.amazonaws.com/serviceaccount/token'
        \\)
    , .{quoted_role});
    defer gpa.free(secret_sql);
    _ = try conn.exec(secret_sql, .{});

    var static_cols = duckdb.StaticVectors(2){};
    var stream = try conn.queryStatic(
        \\SELECT eventSource, count(*)::BIGINT AS events
        \\FROM read_parquet($1, hive_partitioning = true)
        \\WHERE eventTime >= TIMESTAMP '2026-12-01 00:00:00'
        \\GROUP BY eventSource
        \\ORDER BY events DESC
    ,
        .{s3_glob}, // e.g. "s3://corp-audit-lake/cloudtrail/region=us-east-1/dt=2026-12-*/**/*.parquet"
        static_cols.buffer(),
    );
    defer stream.deinit();

    const SummaryRow = struct { eventSource: []const u8, events: i64 };
    var scanner = try stream.scanner(SummaryRow);

    var total_events: u64 = 0;
    while (try scanner.next()) |row| {
        total_events += @intCast(row.events);
    }
    return total_events;
}
```

### 2. Partitioned ZSTD Parquet Export to S3 (`COPY ... TO`)

Ingest columnar slices at `35.6M rows/s` via `ChunkAppender.appendColumns`, then flush compressed, Hive-partitioned Parquet objects to S3:

```zig
pub fn flushEventsToS3(gpa: std.mem.Allocator, conn: *duckdb.Conn, s3_prefix: []const u8) !void {
    _ = try conn.exec(
        "CREATE TEMP TABLE staging (dt DATE, service VARCHAR, latency_ms DOUBLE)",
        .{},
    );

    const day = comptime duckdb.Date.fromYmd(2026, 12, 7) catch unreachable;
    {
        var app = try conn.appender(null, "staging");
        defer app.deinit();
        try app.appendColumns(.{
            &[_]duckdb.Date{ day, day },
            &[_][]const u8{ "checkout-api", "billing-worker" },
            &[_]f64{ 14.2, 8.7 },
        });
        try app.close();
    }

    const safe_dest = try duckdb.quoteLiteral(gpa, s3_prefix); // e.g. "s3://analytics-curated/service_latency"
    defer gpa.free(safe_dest);

    const copy_sql = try std.fmt.allocPrint(gpa,
        \\COPY staging TO {s} (
        \\    FORMAT parquet,
        \\    PARTITION_BY (dt, service),
        \\    COMPRESSION zstd,
        \\    OVERWRITE_OR_IGNORE true
        \\)
    , .{safe_dest});
    defer gpa.free(copy_sql);

    _ = try conn.exec(copy_sql, .{});
}
```

### 3. Amazon S3 Tables & AWS Glue Apache Iceberg Catalogs

DuckDB 2.0's `iceberg` extension attaches directly to **Amazon S3 Tables** (`ENDPOINT_TYPE s3_tables`) and **AWS Glue Data Catalog / SageMaker Lakehouse** (`ENDPOINT_TYPE 'glue'`) using SigV4 credentials from `credential_chain`:

```zig
pub fn queryAwsS3Tables(gpa: std.mem.Allocator, s3_table_bucket_arn: []const u8) !void {
    var db = try duckdb.DB.openInMemory(gpa, .{ .threads = 4 });
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    try conn.execScript(
        \\INSTALL aws;
        \\LOAD aws;
        \\INSTALL httpfs;
        \\LOAD httpfs;
        \\INSTALL iceberg;
        \\LOAD iceberg;
        \\CREATE SECRET (TYPE s3, PROVIDER credential_chain);
    );

    const quoted_arn = try duckdb.quoteLiteral(gpa, s3_table_bucket_arn);
    defer gpa.free(quoted_arn);

    const attach_sql = try std.fmt.allocPrint(gpa,
        \\ATTACH {s} AS s3_lake (
        \\    TYPE iceberg,
        \\    ENDPOINT_TYPE s3_tables
        \\)
    , .{quoted_arn});
    defer gpa.free(attach_sql);
    _ = try conn.exec(attach_sql, .{});

    var static_cols = duckdb.StaticVectors(2){};
    var stream = try conn.queryStatic(
        \\SELECT customer_tier, sum(amount_cents)::BIGINT AS revenue_cents
        \\FROM s3_lake.billing.invoices
        \\WHERE billing_month = $1
        \\GROUP BY customer_tier
    ,
        .{"2026-12"},
        static_cols.buffer(),
    );
    defer stream.deinit();

    while (try stream.nextChunk()) |chunk| {
        const tiers = try chunk.strings(0);
        const revenues = try chunk.slice(i64, 1);
        for (revenues, 0..) |cents, i| {
            _ = tiers.getUnchecked(i);
            _ = cents;
        }
    }
}
```

### 4. Amazon RDS / Aurora IAM Authentication + S3 Federated Joins

DuckDB's `aws` + `postgres` extensions mint short-lived **RDS IAM authentication tokens** automatically (`TYPE rds`), letting a Zig service join live operational metadata in Amazon Aurora PostgreSQL against historical Parquet partitions in S3 without static DB passwords:

```zig
try conn.execScript(
    \\INSTALL aws;
    \\LOAD aws;
    \\INSTALL httpfs;
    \\LOAD httpfs;
    \\INSTALL postgres;
    \\LOAD postgres;
    \\
    \\CREATE SECRET s3_cred (
    \\    TYPE s3,
    \\    PROVIDER credential_chain,
    \\    CHAIN 'env;sso;sts;instance',
    \\    REGION 'us-east-1'
    \\);
    \\
    \\CREATE SECRET aurora_iam (
    \\    TYPE rds,
    \\    PROVIDER credential_chain,
    \\    CHAIN 'env;sso;sts;instance',
    \\    REGION 'us-east-1',
    \\    RDS_HOST 'orders-cluster.cluster-abcdefghijkl.us-east-1.rds.amazonaws.com',
    \\    RDS_PORT '5432',
    \\    RDS_USER 'analytics_ro'
    \\);
    \\
    \\ATTACH 'dbname=orders' AS aurora (TYPE postgres, SECRET aurora_iam, READ_ONLY);
);

var res = try conn.query(
    \\SELECT a.account_id, a.plan_name, count(*)::BIGINT AS archived_events
    \\FROM aurora.public.accounts AS a
    \\JOIN read_parquet('s3://orders-archive/events/year=2026/*.parquet') AS e
    \\  ON e.account_id = a.account_id
    \\WHERE a.region = $1
    \\GROUP BY a.account_id, a.plan_name
,
    .{"us-east-1"},
);
defer res.deinit();
```

---

## Core API Quick Start

### Zero-Copy Columnar Streaming, `Conn.scalar`, RAII `Tx`, `queryAppender`, & Zig UDFs

```zig
const std = @import("std");
const duckdb = @import("duckdb");

fn clampLatency(ms: f64, cap: f64) f64 {
    return @min(ms, cap);
}

pub fn main(init: std.process.Init) !void {
    var db = try duckdb.DB.openInMemory(init.gpa, .{
        .threads = 4,
        .memory_limit = "1GB",
    });
    defer db.deinit();

    var conn = try db.connect();
    defer conn.deinit();

    // Register a native Zig function directly into DuckDB's vectorized engine
    try conn.registerScalarFn("clamp_latency", clampLatency);

    // RAII transaction: automatically rolls back on early error return unless committed
    {
        var tx = try conn.begin();
        defer tx.deinit();
        _ = try conn.exec("CREATE TABLE service_rollups (id BIGINT PRIMARY KEY, p99 DOUBLE)", .{});
        try tx.commit();
    }

    // Stream 2,048-row DataChunks directly into an ON CONFLICT upsert (DuckDB 2.0 queryAppender)
    {
        var qapp = try conn.queryAppender(
            \\INSERT INTO service_rollups
            \\SELECT id, p99 FROM batch
            \\ON CONFLICT (id) DO UPDATE SET p99 = greatest(service_rollups.p99, EXCLUDED.p99)
        ,
            &.{ .bigint, .double },
            .{ .table_name = "batch", .column_names = &.{ "id", "p99" } },
        );
        defer qapp.deinit();
        try qapp.appendColumns(.{ &[_]i64{ 1, 2 }, &[_]f64{ 12.4, 240.0 } });
        try qapp.close();
    }

    // Zero-allocation one-line scalar query calling our Zig UDF
    const capped_max = (try conn.scalar(
        f64,
        "SELECT max(clamp_latency(p99, $1)) FROM service_rollups",
        .{@as(f64, 100.0)},
    )).?;
    _ = capped_max; // 100.0
}
```

### Locked-Down Sandbox for Untrusted / Multi-Tenant SQL

```zig
var db = try duckdb.DB.openInMemory(gpa, .{
    .sandboxed = true, // disables external I/O + auto-extensions and sets lock_configuration = true
    .threads = 2,
    .memory_limit = "256MB",
    .max_temp_directory_size = "512MB",
});
defer db.deinit();

var conn = try db.connect();
defer conn.deinit();

// Attempting `read_parquet('s3://...')`, `COPY ... TO '/etc/...'`, `INSTALL httpfs`,
// `SET enable_external_access = true`, or stacked `SELECT 1; DROP TABLE ...`
// fails deterministically before touching external resources.
```

---

## Development & Verification

```sh
zig build test                           # Unit + DuckDB 2.0 integration + zero-alloc + leak tests
zig build -Doptimize=ReleaseSafe test    # ReleaseSafe bounds + safety verification
zig build -Dsystem_libduckdb=false test  # Test against SHA-pinned DuckDB v2.0.1 archive
zig build -Doptimize=ReleaseFast bench   # Comparative throughput & allocation benchmark
zig build fmt                            # Verify formatting (zig fmt --check)
zig build docs                           # Emit API docs to zig-out/docs
```

## License

MIT License — Copyright (c) 2026 Andrey Maltsev.
