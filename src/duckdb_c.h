#ifndef ZIG_DUCKDB_C_H
#define ZIG_DUCKDB_C_H

/* Enforce at compile time that zig-duckdb never calls deprecated DuckDB 0.x/1.x C APIs. */
#define DUCKDB_API_ALLOW_DEPRECATED 0

#include <duckdb.h>

#if !defined(DUCKDB_API_VERSION_AT_LEAST)
#error "zig-duckdb requires DuckDB 2.0.0+ headers (DUCKDB_API_VERSION_AT_LEAST macro missing)"
#endif

#endif
