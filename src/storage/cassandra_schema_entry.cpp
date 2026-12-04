#include "cassandra_schema_entry.hpp"
#include "cassandra_table_entry.hpp"
#include "cassandra_catalog.hpp"
#include "../include/cassandra_client.hpp"
#include "cassandra_types.hpp"
#include "../include/cassandra_duckdb_compat.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {
namespace cassandra {

CassandraSchemaEntry::CassandraSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, const CassandraKeyspaceRef &keyspace_ref)
    : SchemaCatalogEntry(catalog, info), keyspace_ref(keyspace_ref) {
}

// Implementation of all required virtual methods
optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) {
    throw NotImplementedException("CreateTable not yet implemented");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) {
    throw NotImplementedException("CreateFunction not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info, TableCatalogEntry &table) {
    throw NotImplementedException("CreateIndex not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
    throw NotImplementedException("CreateView not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) {
    throw NotImplementedException("CreateSequence not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateTableFunction(CatalogTransaction transaction, CreateTableFunctionInfo &info) {
    throw NotImplementedException("CreateTableFunction not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateCopyFunction(CatalogTransaction transaction, CreateCopyFunctionInfo &info) {
    throw NotImplementedException("CreateCopyFunction not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction, CreatePragmaFunctionInfo &info) {
    throw NotImplementedException("CreatePragmaFunction not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) {
    throw NotImplementedException("CreateCollation not supported");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
    throw NotImplementedException("CreateType not supported");
}

void CassandraSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
    throw NotImplementedException("Alter not supported");
}

void CassandraSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
    if (type != CatalogType::TABLE_ENTRY) {
        return;
    }
    
    // Get real tables from Cassandra for this keyspace
    auto &cassandra_catalog = catalog.Cast<CassandraCatalog>();
    auto client = cassandra_catalog.GetSharedClient();
    client->GetSession();
    auto table_refs = client->GetTables(keyspace_ref.keyspace_name);
    
    vector<reference<CatalogEntry>> entries;
    for (const auto& table_ref : table_refs) {
        // Names from system_schema are exact: reuse a cached entry or load it once
        auto entry = GetCachedTable(table_ref.table_name);
        if (!entry) {
            entry = StoreTable(LoadTable(table_ref.table_name));
        }
        entries.push_back(*entry);
    }
    
    // Invoke callbacks outside the lock; the entries are owned by this schema
    for (auto &entry : entries) {
        callback(entry.get());
    }
}

void CassandraSchemaEntry::Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
    // Delegate to the main Scan method
    Scan(type, callback);
}

void CassandraSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
    throw NotImplementedException("DropEntry not yet implemented");
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) {
    if (lookup_info.GetCatalogType() != CatalogType::TABLE_ENTRY) {
        return nullptr;
    }
    return LookupTable(lookup_info.GetEntryName());
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::GetCachedTable(const string &table_name) {
    lock_guard<mutex> guard(tables_lock);
    auto it = tables.find(table_name);
    if (it != tables.end()) {
        return it->second.get();
    }
    return nullptr;
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::LookupTable(const string &name) {
    auto &cassandra_catalog = catalog.Cast<CassandraCatalog>();
    auto client = cassandra_catalog.GetSharedClient();
    client->GetSession();
    
    string table_name = name;
    if (!GetCachedTable(name)) {
        // Resolve the exact Cassandra table name: exact match first, else a unique case-insensitive match
        bool found = false;
        bool ambiguous = false;
        for (const auto &ref : client->GetTables(keyspace_ref.keyspace_name)) {
            if (ref.table_name == name) {
                table_name = ref.table_name;
                found = true;
                ambiguous = false;
                break;
            }
            if (StringUtil::CIEquals(ref.table_name, name)) {
                ambiguous = found;
                table_name = ref.table_name;
                found = true;
            }
        }
        if (!found || ambiguous) {
            return nullptr;
        }
    }
    
    // Re-read the columns on every lookup so that changes made in Cassandra (ALTER TABLE) are picked up
    return StoreTable(LoadTable(table_name));
}

unique_ptr<CassandraTableEntry> CassandraSchemaEntry::LoadTable(const string &table_name) {
    auto &cassandra_catalog = catalog.Cast<CassandraCatalog>();
    auto client = cassandra_catalog.GetSharedClient();
    auto session = client->GetSession();
    
    auto table_ref = CassandraTableRef{keyspace_ref.keyspace_name, table_name};
    CreateTableInfo table_info;
#if CASSANDRA_DUCKDB_V2
    table_info.SetTableName(CASS_IDENT(table_name));
    table_info.SetSchema(CASS_IDENT(keyspace_ref.keyspace_name));
#else
    table_info.table = table_name;
    table_info.schema = keyspace_ref.keyspace_name;
#endif
    
    // Get REAL columns from Cassandra dynamically - use shared connection for ATTACH
    string schema_query = "SELECT * FROM \"" + StringUtil::Replace(keyspace_ref.keyspace_name, "\"", "\"\"") + "\".\"" +
                          StringUtil::Replace(table_name, "\"", "\"\"") + "\" LIMIT 1";
    CassStatement* statement = cass_statement_new(schema_query.c_str(), 0);
    CassFuture* result_future = cass_session_execute(session, statement);
    
    if (cass_future_error_code(result_future) != CASS_OK) {
        const char* message;
        size_t message_length;
        cass_future_error_message(result_future, &message, &message_length);
        string error_message(message, message_length);
        cass_future_free(result_future);
        cass_statement_free(statement);
        throw BinderException("Failed to get schema for table '%s.%s': %s", keyspace_ref.keyspace_name, table_name, error_message);
    }
    
    const CassResult* result = cass_future_get_result(result_future);
    try {
        size_t column_count = cass_result_column_count(result);
        
        for (size_t i = 0; i < column_count; i++) {
            const char* column_name;
            size_t name_length;
            cass_result_column_name(result, i, &column_name, &name_length);
            string col_name(column_name, name_length);
            
            // Map Cassandra types to proper DuckDB types
            CassValueType cass_type = cass_result_column_type(result, i);
            LogicalType duckdb_type;
            
            switch (cass_type) {
                case CASS_VALUE_TYPE_UUID:
                case CASS_VALUE_TYPE_TIMEUUID:
                    duckdb_type = LogicalType::UUID;
                    break;
                case CASS_VALUE_TYPE_TIMESTAMP:
                    duckdb_type = LogicalType::TIMESTAMP_TZ;
                    break;
                case CASS_VALUE_TYPE_DOUBLE:
                    duckdb_type = LogicalType::DOUBLE;
                    break;
                case CASS_VALUE_TYPE_INT:
                    duckdb_type = LogicalType::INTEGER;
                    break;
                case CASS_VALUE_TYPE_BIGINT:
                    duckdb_type = LogicalType::BIGINT;
                    break;
                case CASS_VALUE_TYPE_BOOLEAN:
                    duckdb_type = LogicalType::BOOLEAN;
                    break;
                case CASS_VALUE_TYPE_FLOAT:
                    duckdb_type = LogicalType::FLOAT;
                    break;
                case CASS_VALUE_TYPE_SMALL_INT:
                    duckdb_type = LogicalType::SMALLINT;
                    break;
                case CASS_VALUE_TYPE_TINY_INT:
                    duckdb_type = LogicalType::TINYINT;
                    break;
                case CASS_VALUE_TYPE_DATE:
                    duckdb_type = LogicalType::DATE;
                    break;
                case CASS_VALUE_TYPE_TIME:
                    duckdb_type = LogicalType::TIME;
                    break;
                case CASS_VALUE_TYPE_INET:
                    duckdb_type = LogicalType::VARCHAR;  // INET as string
                    break;
                case CASS_VALUE_TYPE_DECIMAL:
                case CASS_VALUE_TYPE_VARINT:
                    duckdb_type = LogicalType::VARCHAR;  // Large numbers as strings
                    break;
                case CASS_VALUE_TYPE_BLOB:
                    duckdb_type = LogicalType::BLOB;
                    break;
                case CASS_VALUE_TYPE_LIST:
                case CASS_VALUE_TYPE_SET:
                case CASS_VALUE_TYPE_MAP:
                    duckdb_type = LogicalType::VARCHAR;  // Collections as JSON strings
                    break;
                default:
                    duckdb_type = LogicalType::VARCHAR;
                    break;
            }
            
            table_info.columns.AddColumn(ColumnDefinition(CASS_IDENT(col_name), duckdb_type));
        }
    } catch (...) {
        if (result) {
            cass_result_free(result);
        }
        cass_future_free(result_future);
        cass_statement_free(statement);
        throw;
    }
    
    if (result) {
        cass_result_free(result);
    }
    cass_future_free(result_future);
    cass_statement_free(statement);
    
    auto table_entry = make_uniq<CassandraTableEntry>(catalog, *this, table_info, table_ref);
    return table_entry;
}

static bool SameColumns(TableCatalogEntry &a, TableCatalogEntry &b) {
    auto &a_columns = a.GetColumns();
    auto &b_columns = b.GetColumns();
    if (a_columns.LogicalColumnCount() != b_columns.LogicalColumnCount()) {
        return false;
    }
    for (idx_t i = 0; i < a_columns.LogicalColumnCount(); i++) {
        auto &a_column = a_columns.GetColumn(LogicalIndex(i));
        auto &b_column = b_columns.GetColumn(LogicalIndex(i));
        // Compare names as strings: DuckDB 2.0 Identifier equality ignores case
        if (CassName(a_column.Name()) != CassName(b_column.Name()) || a_column.Type() != b_column.Type()) {
            return false;
        }
    }
    return true;
}

optional_ptr<CatalogEntry> CassandraSchemaEntry::StoreTable(unique_ptr<CassandraTableEntry> table_entry) {
    lock_guard<mutex> guard(tables_lock);
    auto table_name = CassName(table_entry->name);
    auto it = tables.find(table_name);
    if (it == tables.end()) {
        auto entry = table_entry.get();
        tables[table_name] = std::move(table_entry);
        return entry;
    }
    if (SameColumns(*it->second, *table_entry)) {
        return it->second.get();
    }
    // The columns changed in Cassandra: running queries may still reference the old entry, so keep it alive
    retired_tables.push_back(std::move(it->second));
    it->second = std::move(table_entry);
    return it->second.get();
}

} // namespace cassandra
} // namespace duckdb
