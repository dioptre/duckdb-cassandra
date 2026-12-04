#pragma once

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "../include/cassandra_utils.hpp"
#include "../include/cassandra_duckdb_compat.hpp"

namespace duckdb {
namespace cassandra {

class CassandraTableEntry : public TableCatalogEntry {
public:
    CassandraTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info, const CassandraTableRef &table_ref);

    unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;

    TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;
    
    TableStorageInfo GetStorageInfo(ClientContext &context) override;

    // No rowid/empty virtual columns: the scan has no projection pushdown, so count(*) must read column 0
    virtual_column_map_t GetVirtualColumns() const override;

#if CASSANDRA_DUCKDB_V2
    // DuckDB 2.0 no longer stores the columns in TableCatalogEntry
    const ColumnList &GetColumns() const override;
#endif

private:
    CassandraTableRef table_ref;
#if CASSANDRA_DUCKDB_V2
    ColumnList columns;
#endif
};

} // namespace cassandra
} // namespace duckdb