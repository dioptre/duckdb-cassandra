#pragma once

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "../include/cassandra_utils.hpp"
#include "cassandra_table_entry.hpp"

namespace duckdb {
namespace cassandra {

class CassandraSchemaEntry : public SchemaCatalogEntry {
public:
    CassandraSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, const CassandraKeyspaceRef &keyspace_ref);

    // Required override methods from SchemaCatalogEntry
    optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override;
    optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) override;
    optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info, TableCatalogEntry &table) override;
    optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info) override;
    optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) override;
    optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction, CreateTableFunctionInfo &info) override;
    optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction, CreateCopyFunctionInfo &info) override;
    optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction, CreatePragmaFunctionInfo &info) override;
    optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) override;
    optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info) override;

    void Alter(CatalogTransaction transaction, AlterInfo &info) override;
    void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
    void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
    void DropEntry(ClientContext &context, DropInfo &info) override;
    
    optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;

private:
    // Cached entry for an exact Cassandra table name, or nullptr
    optional_ptr<CatalogEntry> GetCachedTable(const string &table_name);
    // Resolves name (exact match, else a unique case-insensitive match; nullptr if none) and returns an entry
    // with the table's current columns. Cassandra errors are thrown.
    optional_ptr<CatalogEntry> LookupTable(const string &name);
    // Reads the columns of an exact table name from Cassandra; does not touch the cache
    unique_ptr<CassandraTableEntry> LoadTable(const string &table_name);
    // Caches the entry, keeping the existing one when its columns are unchanged
    optional_ptr<CatalogEntry> StoreTable(unique_ptr<CassandraTableEntry> table_entry);

    CassandraKeyspaceRef keyspace_ref;
    mutex tables_lock;
    // Keyed by the exact (case-sensitive) Cassandra table name
    unordered_map<string, unique_ptr<CassandraTableEntry>> tables;
    // Entries replaced after a column change; kept alive because queries may still reference them
    vector<unique_ptr<CassandraTableEntry>> retired_tables;
};

} // namespace cassandra
} // namespace duckdb