const std = @import("std");
const c = @import("duckdb_c");
const errors = @import("errors.zig");
const conn_mod = @import("conn.zig");

const Error = errors.Error;
const Diagnostic = errors.Diagnostic;
const Conn = conn_mod.Conn;

pub const AccessMode = enum {
    automatic,
    read_only,
    read_write,

    pub fn asConfigValue(self: AccessMode) [:0]const u8 {
        return switch (self) {
            .automatic => "AUTOMATIC",
            .read_only => "READ_ONLY",
            .read_write => "READ_WRITE",
        };
    }
};

pub const Setting = struct {
    name: []const u8,
    value: []const u8,
};

pub const Config = struct {
    /// Database access mode (`READ_ONLY` allows concurrent multi-process readers).
    access_mode: AccessMode = .automatic,

    /// One-field security sandbox for untrusted SQL or multi-tenant inputs:
    /// sets `allow_community_extensions = false`, `allow_unsigned_extensions = false`,
    /// `autoinstall_known_extensions = false`, `autoload_known_extensions = false`,
    /// `enable_external_access = false` (blocks filesystem/network reads & `COPY TO`),
    /// and `lock_configuration = true` (prevents SQL `SET` from re-enabling them).
    sandboxed: bool = false,

    /// Optional explicit worker thread count (`threads`).
    threads: ?u32 = null,

    /// Optional explicit memory cap (e.g. `"2GB"`, `"512MB"`).
    memory_limit: ?[]const u8 = null,

    /// Optional cap on temporary disk spill directory size (e.g. `"4GB"`).
    max_temp_directory_size: ?[]const u8 = null,

    /// Optional directory path for temporary spill files (`temp_directory`).
    temp_directory: ?[]const u8 = null,

    /// Arbitrary DuckDB configuration key/value pairs applied before `lock_configuration`.
    extra_settings: []const Setting = &.{},
};

/// Return the runtime `libduckdb` version string (e.g. `"v2.0.1"`).
pub fn libraryVersion() []const u8 {
    const raw = c.duckdb_library_version();
    return if (raw != null) std.mem.span(raw) else "";
}

/// Verify at runtime that the linked `libduckdb` shared library is DuckDB 2.x+,
/// preventing silent ABI corruption if an older 1.x `libduckdb` is on `DYLD_LIBRARY_PATH` / `LD_LIBRARY_PATH`.
pub fn ensureDuckDbV2Runtime() Error!void {
    const ver = libraryVersion();
    const stripped = if (std.mem.startsWith(u8, ver, "v")) ver[1..] else ver;
    const dot = std.mem.indexOfScalar(u8, stripped, '.') orelse return Error.UnsupportedDuckDbVersion;
    const major = std.fmt.parseInt(u32, stripped[0..dot], 10) catch return Error.UnsupportedDuckDbVersion;
    if (major < 2) return Error.UnsupportedDuckDbVersion;
}

/// Owns a `duckdb_database` instance. Borrowed by `Conn` handles (`DB` ownership is never hijacked).
pub const DB = struct {
    allocator: std.mem.Allocator,
    raw_db: c.duckdb_database,

    /// Open an in-memory (`":memory:"` or `null`) or file-backed DuckDB 2.0+ database.
    pub fn open(allocator: std.mem.Allocator, path: ?[]const u8, config: Config) Error!DB {
        return openDiag(allocator, path, config, null);
    }

    pub fn openInMemory(allocator: std.mem.Allocator, config: Config) Error!DB {
        return openDiag(allocator, null, config, null);
    }

    pub fn openDiag(
        allocator: std.mem.Allocator,
        path: ?[]const u8,
        config: Config,
        diag: ?*?Diagnostic,
    ) Error!DB {
        try ensureDuckDbV2Runtime();

        var raw_cfg: c.duckdb_config = null;
        if (c.duckdb_create_config(&raw_cfg) == c.DuckDBError) {
            return Error.ConfigError;
        }
        // Always destroy `duckdb_config` once `duckdb_open_ext` returns.
        defer c.duckdb_destroy_config(&raw_cfg);

        if (config.access_mode != .automatic) {
            if (c.duckdb_set_config(raw_cfg, "access_mode", config.access_mode.asConfigValue().ptr) == c.DuckDBError) {
                return Error.ConfigError;
            }
        }

        if (config.threads) |n| {
            var num_buf: [32]u8 = undefined;
            const s = std.mem.printSentinel(&num_buf, "{d}", .{n}, 0) catch return Error.ConfigError;
            if (c.duckdb_set_config(raw_cfg, "threads", s.ptr) == c.DuckDBError) {
                return Error.ConfigError;
            }
        }

        if (config.memory_limit) |limit| {
            try setConfigOption(allocator, raw_cfg, "memory_limit", limit);
        }

        if (config.max_temp_directory_size) |max_tmp| {
            try setConfigOption(allocator, raw_cfg, "max_temp_directory_size", max_tmp);
        }

        if (config.temp_directory) |tmp_dir| {
            try setConfigOption(allocator, raw_cfg, "temp_directory", tmp_dir);
        }

        for (config.extra_settings) |kv| {
            try setConfigOption(allocator, raw_cfg, kv.name, kv.value);
        }

        if (config.sandboxed) {
            // Applied last so `lock_configuration = true` seals every preceding setting
            // and blocks untrusted SQL from running `SET enable_external_access = true`
            // or auto-installing/loading extensions.
            if (c.duckdb_set_config(raw_cfg, "allow_community_extensions", "false") == c.DuckDBError) {
                return Error.ConfigError;
            }
            if (c.duckdb_set_config(raw_cfg, "allow_unsigned_extensions", "false") == c.DuckDBError) {
                return Error.ConfigError;
            }
            if (c.duckdb_set_config(raw_cfg, "autoinstall_known_extensions", "false") == c.DuckDBError) {
                return Error.ConfigError;
            }
            if (c.duckdb_set_config(raw_cfg, "autoload_known_extensions", "false") == c.DuckDBError) {
                return Error.ConfigError;
            }
            if (c.duckdb_set_config(raw_cfg, "enable_external_access", "false") == c.DuckDBError) {
                return Error.ConfigError;
            }
            if (c.duckdb_set_config(raw_cfg, "lock_configuration", "true") == c.DuckDBError) {
                return Error.ConfigError;
            }
        }

        var path_z: ?errors.StackZ = if (path) |p| try errors.StackZ.init(allocator, p) else null;
        defer if (path_z) |*pz| pz.deinit(allocator);

        const c_path: [*c]const u8 = if (path_z) |*pz| pz.rebind().ptr else ":memory:";
        var raw_db: c.duckdb_database = null;
        var out_err: [*c]u8 = null;
        defer if (out_err != null) c.duckdb_free(out_err);

        if (c.duckdb_open_ext(c_path, &raw_db, raw_cfg, &out_err) == c.DuckDBError) {
            errors.setDiagnostic(allocator, diag, .io, out_err);
            return Error.OpenFailed;
        }

        return .{
            .allocator = allocator,
            .raw_db = raw_db,
        };
    }

    pub fn deinit(self: *DB) void {
        if (self.raw_db != null) {
            c.duckdb_close(&self.raw_db);
            self.raw_db = null;
        }
    }

    /// Open a lightweight connection sharing this `DB`.
    pub fn connect(self: *const DB) Error!Conn {
        return Conn.open(self.allocator, self.raw_db);
    }
};

fn setConfigOption(
    allocator: std.mem.Allocator,
    raw_cfg: c.duckdb_config,
    key: []const u8,
    val: []const u8,
) Error!void {
    var key_z = try errors.StackZ.init(allocator, key);
    defer key_z.deinit(allocator);

    var val_z = try errors.StackZ.init(allocator, val);
    defer val_z.deinit(allocator);

    if (c.duckdb_set_config(raw_cfg, key_z.rebind().ptr, val_z.rebind().ptr) == c.DuckDBError) {
        return Error.ConfigError;
    }
}
