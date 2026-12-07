const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const system_libduckdb = b.option(
        bool,
        "system_libduckdb",
        "Link against a host-installed DuckDB 2.0+ (default: true). When false, fetches the pinned DuckDB 2.0.1 shared library archive.",
    ) orelse true;

    const duckdb_include_dir = b.option(
        []const u8,
        "duckdb_include",
        "Explicit directory containing DuckDB 2.0+ duckdb.h (overrides default system search paths)",
    );
    const duckdb_lib_dir = b.option(
        []const u8,
        "duckdb_lib",
        "Explicit directory containing libduckdb.dylib / libduckdb.so / duckdb.dll",
    );

    const mod = b.addModule("duckdb", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });

    if (!wireDuckDb(b, mod, target, optimize, system_libduckdb, duckdb_include_dir, duckdb_lib_dir)) {
        return;
    }

    const docs_lib = b.addLibrary(.{ .name = "zig_duckdb", .root_module = mod });
    const install_docs = b.addInstallDirectory(.{
        .source_dir = docs_lib.getEmittedDocs(),
        .install_dir = .prefix,
        .install_subdir = "docs",
    });
    b.step("docs", "Generate API documentation into zig-out/docs").dependOn(&install_docs.step);

    const unit_tests = b.addTest(.{
        .root_module = mod,
    });
    const run_unit_tests = b.addRunArtifact(unit_tests);
    run_unit_tests.has_side_effects = true;

    const integration_mod = b.createModule(.{
        .root_source_file = b.path("tests/integration_test.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "duckdb", .module = mod },
        },
    });
    const integration_tests = b.addTest(.{
        .root_module = integration_mod,
    });
    const run_integration_tests = b.addRunArtifact(integration_tests);
    run_integration_tests.has_side_effects = true;

    const test_step = b.step("test", "Run unit and DuckDB 2.0 integration tests");
    test_step.dependOn(&run_unit_tests.step);
    test_step.dependOn(&run_integration_tests.step);

    const bench_mod = b.createModule(.{
        .root_source_file = b.path("tests/bench.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "duckdb", .module = mod },
        },
    });
    const bench_exe = b.addExecutable(.{
        .name = "zig-duckdb-bench",
        .root_module = bench_mod,
    });
    const install_bench = b.addInstallArtifact(bench_exe, .{});
    b.step("bench-compile", "Compile benchmark executable without running").dependOn(&install_bench.step);

    const run_bench = b.addRunArtifact(bench_exe);
    run_bench.has_side_effects = true;
    b.step("bench", "Run streaming scan and DataChunk appender throughput benchmark").dependOn(&run_bench.step);

    const fmt_step = b.step("fmt", "Check formatting with zig fmt --check");
    const fmt_check = b.addFmt(.{
        .paths = &.{ b.path("src"), b.path("tests"), b.path("build.zig"), b.path("build.zig.zon") },
        .check = true,
    });
    fmt_step.dependOn(&fmt_check.step);
}

fn wireDuckDb(
    b: *std.Build,
    mod: *std.Build.Module,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    system_libduckdb: bool,
    duckdb_include_dir: ?[]const u8,
    duckdb_lib_dir: ?[]const u8,
) bool {
    const translate = b.addTranslateC(.{
        .root_source_file = b.path("src/duckdb_c.h"),
        .target = target,
        .optimize = optimize,
    });

    if (system_libduckdb) {
        if (duckdb_include_dir) |inc| {
            translate.addIncludePath(.{ .cwd_relative = inc });
            mod.addIncludePath(.{ .cwd_relative = inc });
        } else {
            for ([_][]const u8{ "/opt/homebrew/include", "/usr/local/include", "/usr/include" }) |inc| {
                if (dirExists(b, inc)) {
                    translate.addIncludePath(.{ .cwd_relative = inc });
                    mod.addIncludePath(.{ .cwd_relative = inc });
                }
            }
        }

        if (duckdb_lib_dir) |lib_dir| {
            mod.addLibraryPath(.{ .cwd_relative = lib_dir });
            mod.addRPath(.{ .cwd_relative = lib_dir });
        } else {
            for ([_][]const u8{ "/opt/homebrew/lib", "/usr/local/lib", "/usr/lib" }) |lib_dir| {
                if (dirExists(b, lib_dir)) {
                    mod.addLibraryPath(.{ .cwd_relative = lib_dir });
                    mod.addRPath(.{ .cwd_relative = lib_dir });
                }
            }
        }
        mod.linkSystemLibrary("duckdb", .{});
    } else {
        const dep_name = pinnedArchiveDepName(target.result) orelse {
            @panic("Unsupported target for -Dsystem_libduckdb=false; install libduckdb 2.0+ and pass -Dsystem_libduckdb=true");
        };
        const dep = b.lazyDependency(dep_name, .{}) orelse return false;
        translate.addIncludePath(dep.path(""));
        mod.addIncludePath(dep.path(""));
        mod.addLibraryPath(dep.path(""));
        mod.addRPath(dep.path(""));
        mod.linkSystemLibrary("duckdb", .{});
    }

    mod.addImport("duckdb_c", translate.createModule());
    return true;
}

fn pinnedArchiveDepName(t: std.Target) ?[]const u8 {
    return switch (t.os.tag) {
        .linux => switch (t.cpu.arch) {
            .x86_64 => "duckdb_linux_amd64",
            .aarch64 => "duckdb_linux_arm64",
            else => null,
        },
        .macos => switch (t.cpu.arch) {
            .aarch64 => "duckdb_macos_arm64",
            .x86_64 => "duckdb_macos_amd64",
            else => null,
        },
        .windows => switch (t.cpu.arch) {
            .x86_64 => "duckdb_windows_amd64",
            else => null,
        },
        else => null,
    };
}

fn dirExists(b: *std.Build, path: []const u8) bool {
    var dir = std.Io.Dir.cwd().openDir(b.graph.io, path, .{}) catch return false;
    dir.close(b.graph.io);
    return true;
}
