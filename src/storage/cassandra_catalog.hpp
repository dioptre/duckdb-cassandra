#pragma once

#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "../include/cassandra_utils.hpp"
#include "cassandra_schema_entry.hpp"

// Forward declaration
namespace duckdb { namespace cassandra { class CassandraClient; } }

namespace duckdb {
namespace cassandra {

class CassandraCatalog : public Catalog {
public:
    CassandraCatalog(AttachedDatabase &db, const string &name, const string &path,
                     AccessMode access_mode, const CassandraConfig &config);
    ~CassandraCatalog() override;

    void Initialize(bool load_builtin) override;
    string GetCatalogType() override;

    optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;
    
    optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction,
                                                  const EntryLookupInfo &schema_lookup,
                                                  OnEntryNotFound if_not_found) override;

    void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;

    void DropSchema(ClientContext &context, DropInfo &info) override;

    PhysicalOperator &PlanCreateTableAs(ClientContext &context,
                                        PhysicalPlanGenerator &planner,
                                        LogicalCreateTable &op,
                                        PhysicalOperator &plan) override;
    PhysicalOperator &PlanInsert(ClientContext &context,
                                 PhysicalPlanGenerator &planner,
                                 LogicalInsert &op,
                                 optional_ptr<PhysicalOperator> plan) override;
    PhysicalOperator &PlanDelete(ClientContext &context,
                                 PhysicalPlanGenerator &planner,
                                 LogicalDelete &op,
                                 PhysicalOperator &plan) override;
    PhysicalOperator &PlanUpdate(ClientContext &context,
                                 PhysicalPlanGenerator &planner,
                                 LogicalUpdate &op,
                                 PhysicalOperator &plan) override;
    
    unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder,
                                                CreateStatement &stmt,
                                                TableCatalogEntry &table,
                                                unique_ptr<LogicalOperator> plan) override;

    DatabaseSize GetDatabaseSize(ClientContext &context) override;
    vector<MetadataBlockInfo> GetMetadataInfo(ClientContext &context) override;

    bool InMemory() override;
    string GetDBPath() override;

public:
    CassandraConfig config; // Make config public so table entries can access it
    
    // Get shared client connection for table operations
    shared_ptr<CassandraClient> GetSharedClient() const;
    
private:
    // Returns the cached schema entry for schema_name (the name as looked up), creating it on first use
    // for keyspace_name (the exact Cassandra keyspace name)
    SchemaCatalogEntry &GetOrCreateSchema(const string &schema_name, const string &keyspace_name);

    shared_ptr<class CassandraClient> client;
    mutex schemas_lock;
    case_insensitive_map_t<unique_ptr<CassandraSchemaEntry>> schemas;
};

} // namespace cassandra
} // namespace duckdb