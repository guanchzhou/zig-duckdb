const std = @import("std");
const c = @import("duckdb_c");

pub const Error = error{
    UnsupportedDuckDbVersion,
    ConfigError,
    OpenFailed,
    ConnectFailed,
    PrepareFailed,
    MultiStatementRejected,
    BindFailed,
    ExecuteFailed,
    TypeMismatch,
    ColumnOutOfBounds,
    RowOutOfBounds,
    NullValue,
    AppenderFailed,
    TransactionFailed,
    FunctionRegistrationFailed,
    InvalidFormat,
    Overflow,
    BufferTooSmall,
    IdentifierInvalid,
    NulByteInInput,
    OutOfMemory,
};

/// Structured diagnostic owned by the caller when an optional `*?Diagnostic` out-parameter is supplied.
pub const Diagnostic = struct {
    kind: ErrorKind = .unknown,
    message: []u8,

    pub fn deinit(self: *Diagnostic, allocator: std.mem.Allocator) void {
        allocator.free(self.message);
    }
};

pub const ErrorKind = enum {
    unknown,
    invalid,
    catalog,
    parser,
    binder,
    constraint,
    transaction,
    out_of_memory,
    io,
    interrupt,
    permission,
    invalid_input,

    pub fn fromDuckDb(raw: c.duckdb_error_type) ErrorKind {
        return switch (raw) {
            c.DUCKDB_ERROR_INVALID => .invalid,
            c.DUCKDB_ERROR_CATALOG => .catalog,
            c.DUCKDB_ERROR_PARSER => .parser,
            c.DUCKDB_ERROR_BINDER => .binder,
            c.DUCKDB_ERROR_CONSTRAINT => .constraint,
            c.DUCKDB_ERROR_TRANSACTION => .transaction,
            c.DUCKDB_ERROR_OUT_OF_MEMORY => .out_of_memory,
            c.DUCKDB_ERROR_IO => .io,
            c.DUCKDB_ERROR_INTERRUPT => .interrupt,
            c.DUCKDB_ERROR_PERMISSION => .permission,
            c.DUCKDB_ERROR_INVALID_INPUT => .invalid_input,
            else => .unknown,
        };
    }
};

pub fn setDiagnostic(
    allocator: std.mem.Allocator,
    out: ?*?Diagnostic,
    kind: ErrorKind,
    c_msg: [*c]const u8,
) void {
    const slot = out orelse return;
    const text = if (c_msg != null) std.mem.span(c_msg) else "DuckDB error";
    const duped = allocator.dupe(u8, text) catch return;
    slot.* = .{
        .kind = kind,
        .message = duped,
    };
}

/// Convert a Zig slice to a NUL-terminated buffer on a stack buffer when small,
/// falling back to heap allocation for long strings. Rejects embedded NUL bytes
/// so C APIs never silently truncate security-sensitive SQL or paths.
pub const StackZ = struct {
    buf: [512]u8 = undefined,
    heap: ?[:0]u8 = null,
    slice: [:0]const u8 = "",

    pub fn init(allocator: std.mem.Allocator, input: []const u8) Error!StackZ {
        if (std.mem.indexOfScalar(u8, input, 0) != null) return Error.NulByteInInput;
        var self = StackZ{};
        if (input.len < self.buf.len) {
            @memcpy(self.buf[0..input.len], input);
            self.buf[input.len] = 0;
            self.slice = self.buf[0..input.len :0];
            return self;
        }
        const owned = allocator.dupeSentinel(u8, input, 0) catch return Error.OutOfMemory;
        self.heap = owned;
        self.slice = owned;
        return self;
    }

    pub fn rebind(self: *StackZ) [:0]const u8 {
        if (self.heap) |h| return h;
        return self.buf[0..self.slice.len :0];
    }

    pub fn deinit(self: *StackZ, allocator: std.mem.Allocator) void {
        if (self.heap) |h| allocator.free(h);
    }
};

/// Quote a SQL identifier (`table`, `column`, `schema`) using SQL standard double-quote escaping.
/// Rejects empty identifiers and embedded NUL bytes.
pub fn quoteIdentifier(allocator: std.mem.Allocator, ident: []const u8) Error![]u8 {
    if (ident.len == 0) return Error.IdentifierInvalid;
    if (std.mem.indexOfScalar(u8, ident, 0) != null) return Error.NulByteInInput;

    var out = std.ArrayList(u8).empty;
    errdefer out.deinit(allocator);
    out.append(allocator, '"') catch return Error.OutOfMemory;
    for (ident) |ch| {
        if (ch == '"') {
            out.appendSlice(allocator, "\"\"") catch return Error.OutOfMemory;
        } else {
            out.append(allocator, ch) catch return Error.OutOfMemory;
        }
    }
    out.append(allocator, '"') catch return Error.OutOfMemory;
    return out.toOwnedSlice(allocator) catch return Error.OutOfMemory;
}

/// Escape a SQL string literal (`'` -> `''`), wrapped in single quotes.
/// Prefer prepared parameter binding (`Stmt.bind`) whenever DuckDB allows parameters;
/// use this only for DDL statements (`COPY`, `ATTACH`, `SET`) where DuckDB syntax requires literals.
pub fn quoteLiteral(allocator: std.mem.Allocator, literal: []const u8) Error![]u8 {
    if (std.mem.indexOfScalar(u8, literal, 0) != null) return Error.NulByteInInput;

    var out = std.ArrayList(u8).empty;
    errdefer out.deinit(allocator);
    out.append(allocator, '\'') catch return Error.OutOfMemory;
    for (literal) |ch| {
        if (ch == '\'') {
            out.appendSlice(allocator, "''") catch return Error.OutOfMemory;
        } else {
            out.append(allocator, ch) catch return Error.OutOfMemory;
        }
    }
    out.append(allocator, '\'') catch return Error.OutOfMemory;
    return out.toOwnedSlice(allocator) catch return Error.OutOfMemory;
}
