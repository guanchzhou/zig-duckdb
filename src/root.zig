//! `zig-duckdb` — Fast, security-hardened Zig 0.17+ driver for DuckDB 2.0+.
//!
//! Built directly on DuckDB 2.0's non-deprecated streaming C API (`duckdb_pending_prepared` ->
//! `duckdb_execute_pending` -> `duckdb_fetch_chunk`) and vectorized `DataChunk` buffers:
//! - Zero-copy columnar `ChunkView` slices + 64-bit validity bitmasks + `StaticVectors(N)`.
//! - Full nested types (`STRUCT`, `LIST`, fixed-size `ARRAY`, `MAP`, `DECIMAL`, `ENUM`, `UUID`).
//! - Vectorized `ChunkAppender` (`duckdb_append_data_chunk`) writing 2048-row chunks at once.
//! - Security-first defaults: runtime DuckDB 2.0+ ABI guard, `.sandboxed = true` immutable
//!   configuration preset, single-statement prepared query enforcement (`Error.MultiStatementRejected`),
//!   NUL-byte input rejection, and leak-free C handle lifetimes.

const std = @import("std");

pub const c = @import("duckdb_c");
pub const errors = @import("errors.zig");
pub const types = @import("types.zig");
pub const vector = @import("vector.zig");
pub const result = @import("result.zig");
pub const stmt = @import("stmt.zig");
pub const appender = @import("appender.zig");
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
pub const Blob = appender.Blob;
pub const Conn = conn.Conn;

pub const DB = db.DB;
pub const Config = db.Config;
pub const AccessMode = db.AccessMode;
pub const Setting = db.Setting;
pub const libraryVersion = db.libraryVersion;
pub const ensureDuckDbV2Runtime = db.ensureDuckDbV2Runtime;

pub const version = std.SemanticVersion{
    .major = 0,
    .minor = 1,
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

test "Uuid roundtrips through DuckDB hugeint sort encoding and hex formatting" {
    const sample = Uuid{
        .bytes = .{ 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10 },
    };
    const encoded = sample.toHugeint();
    const decoded = Uuid.fromHugeint(encoded);
    try testing.expectEqualSlices(u8, &sample.bytes, &decoded.bytes);
    try testing.expectEqualStrings("01234567-89ab-cdef-fedc-ba9876543210", &decoded.formatHex());
}

test {
    testing.refAllDecls(@This());
}
