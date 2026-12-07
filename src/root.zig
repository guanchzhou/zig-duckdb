//! `zig-duckdb` — Fast, security-hardened Zig 0.17+ driver for DuckDB 2.0+.
//!
//! Built directly on DuckDB 2.0's non-deprecated streaming C API (`duckdb_execute_prepared` ->
//! `duckdb_fetch_chunk` with `DUCKDB_API_ALLOW_DEPRECATED = 0`) and vectorized `DataChunk` buffers:
//! - Zero-copy columnar `ChunkView` slices, `StringColumnView`, 64-bit validity bitmasks, and `StaticVectors(N)`.
//! - Zero-allocation `Conn.queryStatic`, `Stmt.streamStatic`, `Conn.scalar`, `Conn.row`, and `StructScanner(T)`.
//! - Full scalar & nested types (`STRUCT`, `LIST`, fixed-size `ARRAY`, `MAP`, `DECIMAL`, `ENUM`, `UUID`,
//!   Parquet/Iceberg `TIMESTAMP_S` / `TIMESTAMP_MS` / `TIMESTAMP_NS`, `HUGEINT` / `UHUGEINT`).
//! - Vectorized `ChunkAppender` (`appendRow`, `@memcpy` `appendColumns`, 3-part `appenderCatalog`,
//!   and DuckDB 2.0 `queryAppender` streaming upserts/`MERGE INTO`).
//! - Comptime-typed vectorized Zig scalar UDFs (`Conn.registerScalarFn`), RAII `Tx` transactions,
//!   and `.sandboxed = true` immutable configuration lockdown.

const std = @import("std");

pub const c = @import("duckdb_c");
pub const errors = @import("errors.zig");
pub const types = @import("types.zig");
pub const vector = @import("vector.zig");
pub const result = @import("result.zig");
pub const stmt = @import("stmt.zig");
pub const appender = @import("appender.zig");
pub const udf = @import("udf.zig");
pub const conn = @import("conn.zig");
pub const db = @import("db.zig");

pub const Error = errors.Error;
pub const ErrorKind = errors.ErrorKind;
pub const Diagnostic = errors.Diagnostic;
pub const quoteIdentifier = errors.quoteIdentifier;
pub const quoteLiteral = errors.quoteLiteral;

pub const TypeId = types.TypeId;
pub const LogicalTypeDesc = types.LogicalTypeDesc;
pub const Date = types.Date;
pub const Time = types.Time;
pub const Timestamp = types.Timestamp;
pub const Interval = types.Interval;
pub const Decimal = types.Decimal;
pub const Uuid = types.Uuid;

pub const VectorView = vector.VectorView;
pub const StringColumnView = vector.StringColumnView;
pub const ListSlice = vector.ListSlice;
pub const ArraySlice = vector.ArraySlice;
pub const StructValue = vector.StructValue;
pub const StructField = vector.StructField;
pub const MapSlice = vector.MapSlice;
pub const StaticVectors = vector.StaticVectors;
pub const StaticColumnBuffer = vector.StaticColumnBuffer;

pub const ChunkView = result.ChunkView;
pub const RowView = result.RowView;
pub const StructScanner = result.StructScanner;
pub const StreamResult = result.StreamResult;

pub const Stmt = stmt.Stmt;
pub const ChunkAppender = appender.ChunkAppender;
pub const QueryAppenderOptions = appender.QueryAppenderOptions;
pub const Blob = appender.Blob;
pub const ScalarUdfOptions = udf.ScalarUdfOptions;
pub const Conn = conn.Conn;
pub const Tx = conn.Tx;

pub const DB = db.DB;
pub const Config = db.Config;
pub const AccessMode = db.AccessMode;
pub const Setting = db.Setting;
pub const libraryVersion = db.libraryVersion;
pub const ensureDuckDbV2Runtime = db.ensureDuckDbV2Runtime;

pub const version = std.SemanticVersion{
    .major = 0,
    .minor = 2,
    .patch = 0,
};

const testing = std.testing;

test "quoteIdentifier escapes embedded double quotes and rejects invalid input" {
    const a = testing.allocator;
    const q1 = try quoteIdentifier(a, "events");
    defer a.free(q1);
    try testing.expectEqualStrings("\"events\"", q1);

    const q2 = try quoteIdentifier(a, "my\"table");
    defer a.free(q2);
    try testing.expectEqualStrings("\"my\"\"table\"", q2);

    try testing.expectError(Error.IdentifierInvalid, quoteIdentifier(a, ""));
    try testing.expectError(Error.NulByteInInput, quoteIdentifier(a, "bad\x00ident"));
}

test "quoteLiteral escapes single quotes and rejects embedded NUL bytes" {
    const a = testing.allocator;
    const q = try quoteLiteral(a, "/tmp/it's/file.parquet");
    defer a.free(q);
    try testing.expectEqualStrings("'/tmp/it''s/file.parquet'", q);

    try testing.expectError(Error.NulByteInInput, quoteLiteral(a, "abc\x00def"));
}

test "Uuid roundtrips through DuckDB hugeint sort encoding, hex formatting, and comptime parse" {
    const comptime_uuid = comptime Uuid.parse("550E8400-E29B-41D4-A716-446655440000") catch unreachable;
    try testing.expectEqualStrings("550e8400-e29b-41d4-a716-446655440000", &comptime_uuid.formatHex());

    const compact = try Uuid.parse("0123456789abcdeffedcba9876543210");
    const encoded = compact.toHugeint();
    const decoded = Uuid.fromHugeint(encoded);
    try testing.expectEqualSlices(u8, &compact.bytes, &decoded.bytes);
    try testing.expectEqualStrings("01234567-89ab-cdef-fedc-ba9876543210", &decoded.formatHex());

    try testing.expectError(Error.InvalidFormat, Uuid.parse("not-a-uuid"));
    try testing.expectError(Error.InvalidFormat, Uuid.parse("550e8400_e29b-41d4-a716-446655440000"));
    try testing.expectError(Error.InvalidFormat, Uuid.parse("550e8400-e29b-41d4-a716-44665544000z"));
}

test "Date, Time, Timestamp, and lossless Decimal helpers work at comptime and runtime" {
    const epoch = comptime Date.fromYmd(1970, 1, 1) catch unreachable;
    try testing.expectEqual(@as(i32, 0), epoch.days);
    try testing.expectEqual(Date.Ymd{ .year = 1970, .month = 1, .day = 1 }, epoch.toYmd());

    const pre_epoch = try Date.fromYmd(1969, 12, 31);
    try testing.expectEqual(@as(i32, -1), pre_epoch.days);
    try testing.expectEqual(Date.Ymd{ .year = 1969, .month = 12, .day = 31 }, pre_epoch.toYmd());

    const leap = try Date.fromYmd(2024, 2, 29);
    var iso_buf: [16]u8 = undefined;
    try testing.expectEqualStrings("2024-02-29", try leap.formatIsoBuf(&iso_buf));
    try testing.expectError(Error.InvalidFormat, Date.fromYmd(2023, 2, 29));
    try testing.expectError(Error.InvalidFormat, Date.fromYmd(2026, 13, 1));

    const dec_day = comptime Date.fromYmd(2026, 12, 1) catch unreachable;
    try testing.expectEqual(@as(i32, 20_788), dec_day.days);
    try testing.expectEqualStrings("2026-12-01", try dec_day.formatIsoBuf(&iso_buf));

    const tm = try Time.fromHms(14, 35, 9, 123_456);
    try testing.expectEqual(Time.Hms{ .hour = 14, .minute = 35, .second = 9, .microsecond = 123_456 }, tm.toHms());
    try testing.expectError(Error.InvalidFormat, Time.fromHms(24, 0, 1, 0));

    const ts_ms = try Timestamp.fromUnixMillis(1_764_590_400_123);
    try testing.expectEqual(@as(i64, 1_764_590_400_123_000), ts_ms.micros);
    try testing.expectEqual(@as(i64, 1_764_590_400), ts_ms.toUnixSeconds());
    try testing.expectError(Error.Overflow, Timestamp.fromUnixSeconds(std.math.maxInt(i64)));

    var dec_buf: [64]u8 = undefined;
    const d1 = Decimal{ .width = 10, .scale = 2, .unscaled = -12345 };
    try testing.expectEqualStrings("-123.45", try d1.formatBuf(&dec_buf));

    const d2 = Decimal{ .width = 10, .scale = 4, .unscaled = 5 };
    try testing.expectEqualStrings("0.0005", try d2.formatBuf(&dec_buf));

    const d3 = Decimal{ .width = 38, .scale = 6, .unscaled = 123_456_789_012_345_678_901_234_567_890 };
    try testing.expectEqualStrings("123456789012345678901234.567890", try d3.formatBuf(&dec_buf));
}

test {
    testing.refAllDecls(@This());
}
