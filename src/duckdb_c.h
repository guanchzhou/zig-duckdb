#ifndef ZIG_DUCKDB_C_H
#define ZIG_DUCKDB_C_H

#include <duckdb.h>

#if !defined(DUCKDB_API_VERSION_AT_LEAST)
#error "zig-duckdb requires DuckDB 2.0.0+ headers (DUCKDB_API_VERSION_AT_LEAST macro missing)"
#endif

#endif
