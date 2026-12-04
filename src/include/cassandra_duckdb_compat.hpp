#pragma once

#include "duckdb.hpp"

// DuckDB 2.0 turned catalog names into Identifier, made FlatVector::GetData read-only and renamed a few setters.
// trigger_catalog_entry.hpp first ships in 2.0.0 (identifier.hpp and the setters were backported to 1.5.6),
// so its presence marks the 2.0 API. Pass -DCASSANDRA_DUCKDB_V2=0/1 to override the detection.
#ifndef CASSANDRA_DUCKDB_V2
#define CASSANDRA_DUCKDB_V2 0
#if defined(__has_include)
#if __has_include("duckdb/catalog/catalog_entry/trigger_catalog_entry.hpp")
#undef CASSANDRA_DUCKDB_V2
#define CASSANDRA_DUCKDB_V2 1
#endif
#endif
#endif

#if CASSANDRA_DUCKDB_V2
#include "duckdb/common/identifier.hpp"
#define CASS_IDENT(s) Identifier(s)
#else
#define CASS_IDENT(s) (s)
#endif

namespace duckdb {
namespace cassandra {

#if CASSANDRA_DUCKDB_V2
using CassNameList = vector<Identifier>;
#else
using CassNameList = vector<string>;
#endif

// Writable data of a flat vector
template <class T>
T *CassFlatData(Vector &vector) {
#if CASSANDRA_DUCKDB_V2
    return FlatVector::GetDataMutable<T>(vector);
#else
    return FlatVector::GetData<T>(vector);
#endif
}

inline void CassSetCardinality(DataChunk &chunk, idx_t count) {
#if CASSANDRA_DUCKDB_V2
    chunk.SetChildCardinality(count);
#else
    chunk.SetCardinality(count);
#endif
}

// A catalog name (string on 1.x, Identifier on 2.0) as a string
template <class T>
string CassName(const T &name) {
    return string(name.c_str());
}

} // namespace cassandra
} // namespace duckdb
