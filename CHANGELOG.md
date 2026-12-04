# Changelog

All notable changes to `zig-duckdb` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-01

### Added

- Clean-sheet Zig 0.17+ driver targeting DuckDB 2.0.0+ (`v2.0.1`).
- Non-deprecated streaming execution pipeline (`duckdb_pending_prepared` -> `duckdb_execute_pending` -> `duckdb_fetch_chunk`) via `StreamResult`.
- Zero-copy columnar `ChunkView` slices, 64-bit validity bitmasks, `StaticVectors(N)` stack allocation helper, inline `<=12` byte `duckdb_string_t` decoding, and comptime `RowView.scan(T)` struct projection.
- Recursive nested composite type support: `STRUCT` (including direct comptime Zig struct decoding), `LIST`, fixed-size `ARRAY`, `MAP`, `DECIMAL`, `ENUM`, and `UUID`.
- High-throughput vectorized `ChunkAppender` (`duckdb_create_data_chunk` + `duckdb_append_data_chunk`) writing 2,048-row columnar batches.
- Security-first defaults and sandboxing:
  - Runtime DuckDB 2.0+ ABI guard (`ensureDuckDbV2Runtime`).
  - `.sandboxed = true` preset on `DB.open` (`allow_community_extensions = false`, `allow_unsigned_extensions = false`, `enable_external_access = false`, and `lock_configuration = true` so untrusted SQL cannot re-enable external access via `SET`).
  - Single-statement enforcement in `Stmt.prepare` / `Conn.query` / `Conn.exec` via `duckdb_extract_statements` (`Error.MultiStatementRejected`), with explicit `Conn.execScript` for DDL scripts.
  - Embedded NUL-byte rejection (`Error.NulByteInInput`) and SQL identifier/literal escaping helpers (`quoteIdentifier`, `quoteLiteral`).
  - Thread-safe query cancellation (`Conn.interrupt`) and deterministic RAII cleanup across every DuckDB C handle.
