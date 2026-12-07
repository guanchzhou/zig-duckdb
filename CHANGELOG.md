# Changelog

All notable changes to `zig-duckdb` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-07

### Added

- **Zero-allocation streaming & one-line query helpers:**
  - `Conn.queryStatic` and `Stmt.streamStatic` backed by `StaticVectors(N).buffer()` (`0` Zig heap allocations, enforced via `std.testing.FailingAllocator`).
  - `Conn.scalar(T, sql, params)` and `Conn.row(StructT, sql, params)` zero-allocation convenience helpers with comptime dangling-slice rejection.
  - `StreamResult.scanner(T)` (`StructScanner(T)`) to resolve Zig struct field names to DuckDB column indices once upfront rather than per row.
  - Safe zero-copy `StringColumnView` (`chunk.strings(col_idx)` / `vec.strings()`) over `VARCHAR` and `BLOB` vectors.
- **Bulk columnar & DuckDB 2.0 query/catalog appenders:**
  - `ChunkAppender.appendColumns` for `@memcpy`-accelerated columnar slice ingestion into 2,048-row `DataChunk` buffers.
  - `Conn.appenderCatalog` (`duckdb_appender_create_ext`) for 3-part `catalog.schema.table` targets (attached Iceberg, Amazon S3 Tables, RDS/PostgreSQL, and DuckDB catalogs).
  - `Conn.queryAppender` (`duckdb_appender_create_query`) to stream 2,048-row `DataChunk` batches directly into `INSERT ... ON CONFLICT DO UPDATE`, `MERGE INTO`, `UPDATE`, or `DELETE`.
  - Full `ChunkAppender` support for `Time`, `Interval`, `Decimal` (all 4 backing widths: `i16`, `i32`, `i64`, `i128`), `i128` (`HUGEINT`), `u128` (`UHUGEINT`), and `TIMESTAMP_S` / `TIMESTAMP_MS` / `TIMESTAMP_NS`.
- **Comptime-typed vectorized Zig scalar UDFs (`Conn.registerScalarFn`):**
  - Registers native Zig functions (`bool`, integer/float scalars, `i128`/`u128`, temporals, `Uuid`, `[]const u8`) on DuckDB's vectorized execution engine with automatic SQL `NULL` propagation, optional `?T` special `NULL` handling, and `!T` error-union propagation.
- **RAII transactions (`Conn.begin` -> `Tx`):**
  - Automatic `ROLLBACK` in `Tx.deinit()` when `commit()` is not reached.
- **Temporal, `Uuid`, and `Decimal` utilities:**
  - Comptime-capable `Date.fromYmd` / `Date.toYmd` / `Date.formatIsoBuf`, `Time.fromHms` / `Time.toHms`, `Timestamp.fromUnixSeconds` / `fromUnixMillis` / `fromUnixNanos`, `Uuid.parse`, and lossless `Decimal.formatBuf`.
  - `VectorView.get(Timestamp, row)` now transparently decodes Parquet/Arrow/Iceberg `TIMESTAMP_S`, `TIMESTAMP_MS`, and `TIMESTAMP_NS` columns, and `VectorView.slice(T)` supports `Date`, `Time`, `Timestamp`, and `Interval`.
- **Benchmarks & AWS Lakehouse documentation:**
  - Comparative throughput and allocation benchmark (`zig build -Doptimize=ReleaseFast bench` and CI `bench-compile` gate) plus DuckDB 2.0 AWS S3 / EKS IRSA / S3 Tables Iceberg / Aurora IAM examples.

### Changed

- Enforced `#define DUCKDB_API_ALLOW_DEPRECATED 0` in `src/duckdb_c.h` to reject all deprecated DuckDB 0.x/1.x C API symbols at compile time.
- Switched `Stmt.bind` on `[]const u8` from `duckdb_create_varchar_length` + `duckdb_bind_value` to zero-allocation `duckdb_bind_varchar_length`.
- Switched `Stmt.streamEx` to `duckdb_execute_prepared` -> `duckdb_fetch_chunk` for full multi-threaded parallel scan throughput.
- Made `StructValue.fieldByName` and `ChunkView.columnByName` case-insensitive to match SQL identifier semantics.
- Enriched `sbom.cdx.json` with SHA-256 digests and PURLs for all 5 pinned DuckDB `v2.0.1` shared library archives.

### Security

- `.sandboxed = true` on `DB.open` now also sets `autoinstall_known_extensions = false` and `autoload_known_extensions = false` prior to `lock_configuration = true`.

## [0.1.0] - 2026-12-01

### Added

- Clean-sheet Zig 0.17+ driver targeting DuckDB 2.0.0+ (`v2.0.1`).
- Non-deprecated streaming execution pipeline via `StreamResult`.
- Zero-copy columnar `ChunkView` slices, 64-bit validity bitmasks, `StaticVectors(N)` stack allocation helper, inline `<=12` byte `duckdb_string_t` decoding, and comptime `RowView.scan(T)` struct projection.
- Recursive nested composite type support: `STRUCT` (including direct comptime Zig struct decoding), `LIST`, fixed-size `ARRAY`, `MAP`, `DECIMAL`, `ENUM`, and `UUID`.
- High-throughput vectorized `ChunkAppender` (`duckdb_create_data_chunk` + `duckdb_append_data_chunk`) writing 2,048-row columnar batches.
- Security-first defaults and sandboxing:
  - Runtime DuckDB 2.0+ ABI guard (`ensureDuckDbV2Runtime`).
  - `.sandboxed = true` preset on `DB.open` (`allow_community_extensions = false`, `allow_unsigned_extensions = false`, `enable_external_access = false`, and `lock_configuration = true` so untrusted SQL cannot re-enable external access via `SET`).
  - Single-statement enforcement in `Stmt.prepare` / `Conn.query` / `Conn.exec` via `duckdb_extract_statements` (`Error.MultiStatementRejected`), with explicit `Conn.execScript` for DDL scripts.
  - Embedded NUL-byte rejection (`Error.NulByteInInput`) and SQL identifier/literal escaping helpers (`quoteIdentifier`, `quoteLiteral`).
  - Thread-safe query cancellation (`Conn.interrupt`) and deterministic RAII cleanup across every DuckDB C handle.
