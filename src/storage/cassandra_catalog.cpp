#include "cassandra_catalog.hpp"
#include "duckdb/common/string_util.hpp"
#include "cassandra_schema_entry.hpp"
#include "../include/cassandra_client.hpp"
#include "../include/cassandra_duckdb_compat.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {
namespace cassandra {

CassandraCatalog::CassandraCatalog(AttachedDatabase &db, const string &name, const string &path,
                                   AccessMode access_mode, const CassandraConfig &config)
    : Catalog(db), config(config) {
    
    client = make_shared_ptr<CassandraClient>(config);
}

CassandraCatalog::~CassandraCatalog() = default;

void CassandraCatalog::Initialize(bool load_builtin) {
    
    // Create the default schema (keyspace) 
    if (!config.keyspace.empty()) {
        // The schema will be created on-demand via LookupSchema
    }
}

string CassandraCatalog::GetCatalogType() {
    return "cassandra";
}

optional_ptr<CatalogEntry> CassandraCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
    if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
        throw NotImplementedException("REPLACE not supported for CREATE KEYSPACE");
    }

#if CASSANDRA_DUCKDB_V2
    auto schema_name = CassName(info.SchemaName());
#else
    auto schema_name = info.schema;
#endif
    auto keyspace_ref = CassandraKeyspaceRef{schema_name};
    
    if (client->KeyspaceExists(schema_name)) {
        if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
            return nullptr;
        }
        throw CatalogException("Keyspace \"%s\" already exists", schema_name);
    }

    client->CreateKeyspace(info, keyspace_ref);
    return nullptr;
}

optional_ptr<SchemaCatalogEntry> CassandraCatalog::LookupSchema(CatalogTransaction transaction,
                                                                const EntryLookupInfo &schema_lookup,
                                                                OnEntryNotFound if_not_found) {
    auto schema_name = schema_lookup.GetEntryName();
    
    // For Cassandra, we should default to the configured keyspace if no schema specified
    if (schema_name.empty() || schema_name == "main") {
        schema_name = config.keyspace.empty() ? "sfpla" : config.keyspace;
    }
    
    {
        lock_guard<mutex> guard(schemas_lock);
        auto it = schemas.find(schema_name);
        if (it != schemas.end()) {
            return it->second.get();
        }
    }
    
    // Resolve the exact keyspace name: exact match first, else a unique case-insensitive match
    string keyspace_name = schema_name;
    bool ambiguous = false;
    bool found = false;
    for (const auto &ks : client->GetKeyspaces()) {
        if (ks.keyspace_name == schema_name) {
            keyspace_name = ks.keyspace_name;
            found = true;
            ambiguous = false;
            break;
        }
        if (StringUtil::CIEquals(ks.keyspace_name, schema_name)) {
            ambiguous = found;
            keyspace_name = ks.keyspace_name;
            found = true;
        }
    }
    if (ambiguous) {
        keyspace_name = schema_name;
    }
    return &GetOrCreateSchema(schema_name, keyspace_name);
}

void CassandraCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
    auto keyspaces = client->GetKeyspaces();
    vector<reference<SchemaCatalogEntry>> entries;
    for (const auto& ks : keyspaces) {
        entries.push_back(GetOrCreateSchema(ks.keyspace_name, ks.keyspace_name));
    }
    
    // Invoke callbacks outside the lock; the entries are owned by this catalog
    for (auto &entry : entries) {
        callback(entry.get());
    }
}

SchemaCatalogEntry &CassandraCatalog::GetOrCreateSchema(const string &schema_name, const string &keyspace_name) {
    lock_guard<mutex> guard(schemas_lock);
    auto it = schemas.find(schema_name);
    if (it != schemas.end()) {
        return *it->second;
    }
    
    auto keyspace_ref = client->GetKeyspace(keyspace_name);
    CreateSchemaInfo schema_info;
#if CASSANDRA_DUCKDB_V2
    schema_info.SetSchema(CASS_IDENT(schema_name));
#else
    schema_info.schema = schema_name;
#endif
    auto schema_entry = make_uniq<CassandraSchemaEntry>(*this, schema_info, keyspace_ref);
    auto &result = *schema_entry;
    schemas[schema_name] = std::move(schema_entry);
    return result;
}

void CassandraCatalog::DropSchema(ClientContext &context, DropInfo &info) {
#if CASSANDRA_DUCKDB_V2
    auto keyspace_name = CassName(info.GetQualifiedName().Name());
#else
    auto keyspace_name = info.name;
#endif
    if (!client->KeyspaceExists(keyspace_name)) {
        if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
            return;
        }
        throw CatalogException("Keyspace \"%s\" does not exist", keyspace_name);
    }

    client->DropKeyspace(info);
}

PhysicalOperator &CassandraCatalog::PlanCreateTableAs(ClientContext &context,
                                                       PhysicalPlanGenerator &planner,
                                                       LogicalCreateTable &op,
                                                       PhysicalOperator &plan) {
    throw NotImplementedException("CREATE TABLE AS not supported for Cassandra");
}

PhysicalOperator &CassandraCatalog::PlanInsert(ClientContext &context,
                                                PhysicalPlanGenerator &planner,
                                                LogicalInsert &op,
                                                optional_ptr<PhysicalOperator> plan) {
    throw NotImplementedException("INSERT not yet supported for Cassandra");
}

PhysicalOperator &CassandraCatalog::PlanDelete(ClientContext &context,
                                                PhysicalPlanGenerator &planner,
                                                LogicalDelete &op,
                                                PhysicalOperator &plan) {
    throw NotImplementedException("DELETE not supported for Cassandra");
}

PhysicalOperator &CassandraCatalog::PlanUpdate(ClientContext &context,
                                                PhysicalPlanGenerator &planner,
                                                LogicalUpdate &op,
                                                PhysicalOperator &plan) {
    throw NotImplementedException("UPDATE not supported for Cassandra");
}

unique_ptr<LogicalOperator> CassandraCatalog::BindCreateIndex(Binder &binder,
                                                              CreateStatement &stmt,
                                                              TableCatalogEntry &table,
                                                              unique_ptr<LogicalOperator> plan) {
    throw NotImplementedException("CREATE INDEX not supported for Cassandra");
}

DatabaseSize CassandraCatalog::GetDatabaseSize(ClientContext &context) {
    DatabaseSize result;
    result.total_blocks = 0;
    result.block_size = 0;
    result.free_blocks = 0;
    result.used_blocks = 0;
    result.bytes = 0;
    return result;
}

vector<MetadataBlockInfo> CassandraCatalog::GetMetadataInfo(ClientContext &context) {
    return vector<MetadataBlockInfo>();
}

bool CassandraCatalog::InMemory() {
    return false;
}

string CassandraCatalog::GetDBPath() {
    return CassName(GetName());
}

shared_ptr<CassandraClient> CassandraCatalog::GetSharedClient() const {
    return client;
}

} // namespace cassandra
} // namespace duckdb