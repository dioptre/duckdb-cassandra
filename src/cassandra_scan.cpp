#include "cassandra_scan.hpp"
#include "cassandra_client.hpp"
#include "cassandra_utils.hpp"
#include "cassandra_types.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {
namespace cassandra {

// Decode a Cassandra big-endian signed varint byte array to a decimal string.
// scale == 0 → integer; scale > 0 → N decimal places; scale < 0 → multiply by 10^|scale|.
static std::string cassandra_decimal_to_string(const cass_byte_t* data, size_t size, cass_int32_t scale) {
    if (size == 0) return "0";

    bool negative = (data[0] & 0x80) != 0;

    // Reconstruct signed int64 via big-endian two's complement (covers most practical values).
    if (size <= 8) {
        uint64_t val_u = negative ? ~0ULL : 0ULL;
        for (size_t i = 0; i < size; i++) {
            val_u = (val_u << 8) | data[i];
        }
        int64_t unscaled = static_cast<int64_t>(val_u);

        if (scale <= 0) {
            int64_t multiplier = 1;
            for (int s = 0; s < -scale && s < 18; s++) multiplier *= 10;
            return std::to_string(unscaled * multiplier);
        }

        bool neg = unscaled < 0;
        uint64_t abs_val = neg ? (unscaled == INT64_MIN ? (uint64_t)INT64_MAX + 1 : (uint64_t)(-unscaled))
                                : (uint64_t)unscaled;
        std::string digits = std::to_string(abs_val);

        if ((int)digits.size() <= scale) {
            std::string padding(scale - (int)digits.size(), '0');
            return (neg ? "-0." : "0.") + padding + digits;
        }
        size_t int_len = digits.size() - scale;
        return (neg ? "-" : "") + digits.substr(0, int_len) + "." + digits.substr(int_len);
    }

    // Fallback for very large varints: hex representation.
    std::string hex = negative ? "-0x" : "0x";
    for (size_t i = 0; i < size; i++) {
        char buf[3];
        snprintf(buf, sizeof(buf), "%02x", data[i]);
        hex += buf;
    }
    return hex;
}

// CassandraScanBindData is now defined in cassandra_scan.hpp

struct CassandraScanGlobalState : public GlobalTableFunctionState {
    shared_ptr<CassandraClient> client;
    CassIterator* result_iterator;
    const CassResult* result;
    bool finished;
    
    CassandraScanGlobalState() : result_iterator(nullptr), result(nullptr), finished(false) {}
    
    ~CassandraScanGlobalState() {
        if (result_iterator) {
            cass_iterator_free(result_iterator);
        }
        if (result) {
            cass_result_free(result);
        }
    }
};

static unique_ptr<FunctionData> CassandraScanBind(ClientContext &context, TableFunctionBindInput &input,
                                                  vector<LogicalType> &return_types, vector<string> &names) {
    auto bind_data = make_uniq<CassandraScanBindData>();
    
    if (input.inputs.empty()) {
        throw BinderException("cassandra_scan requires a table name");
    }
    
    auto table_name = StringValue::Get(input.inputs[0]);
    
    // Parse table name - format: keyspace.table
    auto dot_pos = table_name.find('.');
    if (dot_pos != string::npos) {
        bind_data->table_ref.keyspace_name = table_name.substr(0, dot_pos);
        bind_data->table_ref.table_name = table_name.substr(dot_pos + 1);
    } else {
        throw BinderException("Table name must include keyspace: keyspace.table");
    }
    
    // Set default configuration
    bind_data->config = CassandraConfig();
    
    // Parse named parameters
    for (auto &kv : input.named_parameters) {
        auto lower_key = StringUtil::Lower(kv.first);
        if (lower_key == "contact_points" || lower_key == "host") {
            bind_data->config.contact_points = StringValue::Get(kv.second);
        } else if (lower_key == "port") {
            bind_data->config.port = IntegerValue::Get(kv.second);
        } else if (lower_key == "username") {
            bind_data->config.username = StringValue::Get(kv.second);
        } else if (lower_key == "password") {
            bind_data->config.password = StringValue::Get(kv.second);
        } else if (lower_key == "ssl" || lower_key == "use_ssl") {
            bind_data->config.use_ssl = BooleanValue::Get(kv.second);
        } else if (lower_key == "certfile") {
            bind_data->config.cert_file_hex = StringValue::Get(kv.second);
            bind_data->config.use_ssl = true;
        } else if (lower_key == "userkey") {
            bind_data->config.user_key_hex = StringValue::Get(kv.second);
            bind_data->config.use_ssl = true;
        } else if (lower_key == "usercert") {
            bind_data->config.user_cert_hex = StringValue::Get(kv.second);
            bind_data->config.use_ssl = true;
        } else if (lower_key == "client_id") {
            bind_data->config.client_id = StringValue::Get(kv.second);
            bind_data->config.use_astra = true;
        } else if (lower_key == "client_secret") {
            bind_data->config.client_secret = StringValue::Get(kv.second);
            bind_data->config.use_astra = true;
        } else if (lower_key == "astra_host") {
            bind_data->config.astra_host = StringValue::Get(kv.second);
        } else if (lower_key == "astra_port") {
            bind_data->config.astra_port = IntegerValue::Get(kv.second);
        } else if (lower_key == "astra_dc") {
            bind_data->config.astra_dc = StringValue::Get(kv.second);
        } else if (lower_key == "astra_ca_cert") {
            bind_data->config.astra_ca_cert = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_cert") {
            bind_data->config.astra_client_cert = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_key") {
            bind_data->config.astra_client_key = StringValue::Get(kv.second);
        } else if (lower_key == "astra_ca_cert_b64") {
            bind_data->config.astra_ca_cert_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_cert_b64") {
            bind_data->config.astra_client_cert_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_key_b64") {
            bind_data->config.astra_client_key_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "certfile_b64") {
            bind_data->config.certfile_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "usercert_b64") {
            bind_data->config.usercert_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "userkey_b64") {
            bind_data->config.userkey_b64 = StringValue::Get(kv.second);
        }
    }
    
    // Get schema by doing a LIMIT 1 query and extracting metadata
    // Create or reuse connection during bind phase
    try {
        shared_ptr<CassandraClient> client;
        if (bind_data->reused_connection) {
            // Use existing connection (e.g., from ATTACH catalog)
            client = bind_data->reused_connection;
        } else {
            // Create new connection for direct function calls
            bind_data->reused_connection = make_shared_ptr<CassandraClient>(bind_data->config);
            client = bind_data->reused_connection;
        }
        string schema_query = "SELECT * FROM " + bind_data->table_ref.keyspace_name + "." + bind_data->table_ref.table_name + " LIMIT 1";
        
        auto session = client->GetSession();
        CassStatement* statement = cass_statement_new(schema_query.c_str(), 0);
        CassFuture* result_future = cass_session_execute(session, statement);
        
        if (cass_future_error_code(result_future) == CASS_OK) {
            const CassResult* result = cass_future_get_result(result_future);
            size_t column_count = cass_result_column_count(result);
            
            for (size_t i = 0; i < column_count; i++) {
                const char* column_name;
                size_t name_length;
                cass_result_column_name(result, i, &column_name, &name_length);
                CassValueType column_type = cass_result_column_type(result, i);
                
                string col_name(column_name, name_length);
                names.push_back(col_name);
                
                // Map types properly - use CORRECT types for binding
                LogicalType duckdb_type;
                switch (column_type) {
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
                
                return_types.push_back(duckdb_type);
            }
            
            cass_result_free(result);
        }
        
        cass_future_free(result_future);
        cass_statement_free(statement);
        
    } catch (const std::exception& e) {
        throw BinderException("Failed to get schema for table '%s': %s", 
                            table_name.c_str(), e.what());
    }
    
    // Ensure we have at least one column
    if (names.empty()) {
        throw BinderException("Table '%s' has no columns or does not exist", 
                            table_name.c_str());
    }
    
    return std::move(bind_data);
}

static unique_ptr<GlobalTableFunctionState> CassandraScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
    auto bind_data = input.bind_data->Cast<CassandraScanBindData>();
    auto result = make_uniq<CassandraScanGlobalState>();
    
    // Reuse connection from bind phase
    if (bind_data.reused_connection) {
        result->client = bind_data.reused_connection;
    } else {
        result->client = make_shared_ptr<CassandraClient>(bind_data.config);
    }
    
    // Execute the actual data query
    string query = "SELECT * FROM " + bind_data.table_ref.keyspace_name + "." + bind_data.table_ref.table_name;
    
    auto session = result->client->GetSession();
    CassStatement* statement = cass_statement_new(query.c_str(), 0);
    CassFuture* query_future = cass_session_execute(session, statement);
    
    if (cass_future_error_code(query_future) == CASS_OK) {
        result->result = cass_future_get_result(query_future);
        result->result_iterator = cass_iterator_from_result(result->result);
        result->finished = false;
    } else {
        result->finished = true;
    }
    
    cass_future_free(query_future);
    cass_statement_free(statement);
    
    return std::move(result);
}

static void CassandraScanExecute(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
    auto &gstate = data.global_state->Cast<CassandraScanGlobalState>();
    
    if (gstate.finished || !gstate.result_iterator) {
        output.SetCardinality(0);
        return;
    }
    
    idx_t row_count = 0;
    const idx_t chunk_size = STANDARD_VECTOR_SIZE;
    
    while (row_count < chunk_size && cass_iterator_next(gstate.result_iterator)) {
        const CassRow* row = cass_iterator_get_row(gstate.result_iterator);
        size_t column_count = cass_result_column_count(gstate.result);
        
        for (size_t col_idx = 0; col_idx < column_count && col_idx < output.ColumnCount(); col_idx++) {
            const CassValue* value = cass_row_get_column(row, col_idx);
            auto &vector = output.data[col_idx];
            
            // Handle NULL values first  
            bool is_null = cass_value_is_null(value);
            if (is_null) {
                FlatVector::Validity(vector).SetInvalid(row_count);  // Direct call like DuckDB internals
                
                // Store appropriate default values even for NULLs (required by DuckDB)
                LogicalType expected_type = vector.GetType();
                switch (expected_type.id()) {
                    case LogicalTypeId::UUID: {
                        auto data_ptr = FlatVector::GetData<hugeint_t>(vector);
                        data_ptr[row_count] = hugeint_t(0);
                        break;
                    }
                    case LogicalTypeId::TIMESTAMP_TZ: {
                        auto data_ptr = FlatVector::GetData<timestamp_t>(vector);
                        data_ptr[row_count] = timestamp_t(0);
                        break;
                    }
                    case LogicalTypeId::DOUBLE: {
                        auto data_ptr = FlatVector::GetData<double>(vector);
                        data_ptr[row_count] = 0.0;
                        break;
                    }
                    case LogicalTypeId::INTEGER: {
                        auto data_ptr = FlatVector::GetData<int32_t>(vector);
                        data_ptr[row_count] = 0;
                        break;
                    }
                    case LogicalTypeId::BIGINT: {
                        auto data_ptr = FlatVector::GetData<int64_t>(vector);
                        data_ptr[row_count] = 0;
                        break;
                    }
                    case LogicalTypeId::BOOLEAN: {
                        auto data_ptr = FlatVector::GetData<bool>(vector);
                        data_ptr[row_count] = false;
                        break;
                    }
                    case LogicalTypeId::FLOAT: {
                        auto data_ptr = FlatVector::GetData<float>(vector);
                        data_ptr[row_count] = 0.0f;
                        break;
                    }
                    case LogicalTypeId::SMALLINT: {
                        auto data_ptr = FlatVector::GetData<int16_t>(vector);
                        data_ptr[row_count] = 0;
                        break;
                    }
                    case LogicalTypeId::TINYINT: {
                        auto data_ptr = FlatVector::GetData<int8_t>(vector);
                        data_ptr[row_count] = 0;
                        break;
                    }
                    case LogicalTypeId::DATE: {
                        auto data_ptr = FlatVector::GetData<date_t>(vector);
                        data_ptr[row_count] = date_t(0);
                        break;
                    }
                    case LogicalTypeId::TIME: {
                        auto data_ptr = FlatVector::GetData<dtime_t>(vector);
                        data_ptr[row_count] = dtime_t(0);
                        break;
                    }
                    case LogicalTypeId::BLOB:
                    case LogicalTypeId::VARCHAR:
                    default: {
                        auto data_ptr = FlatVector::GetData<string_t>(vector);
                        data_ptr[row_count] = StringVector::AddString(vector, "", 0);
                        break;
                    }
                }
                continue;  // Skip regular data processing for NULL values
            }
            
            // Only process non-NULL values
            LogicalType expected_type = vector.GetType();
            CassValueType value_type = cass_value_type(value);
            
            switch (expected_type.id()) {
                    case LogicalTypeId::UUID: {
                        auto data_ptr = FlatVector::GetData<hugeint_t>(vector);
                        CassUuid uuid_val;
                        cass_value_get_uuid(value, &uuid_val);
                        char uuid_str[CASS_UUID_STRING_LENGTH];
                        cass_uuid_string(uuid_val, uuid_str);
                        hugeint_t uuid_hugeint;
                        if (UUID::FromCString(uuid_str, strlen(uuid_str), uuid_hugeint)) {
                            data_ptr[row_count] = uuid_hugeint;
                        } else {
                            FlatVector::Validity(vector).SetInvalid(row_count);
                        }
                        break;
                    }
                    case LogicalTypeId::TIMESTAMP_TZ: {
                        auto data_ptr = FlatVector::GetData<timestamp_t>(vector);
                        cass_int64_t timestamp_ms;
                        cass_value_get_int64(value, &timestamp_ms);
                        data_ptr[row_count] = timestamp_t(timestamp_ms * 1000);
                        break;
                    }
                    case LogicalTypeId::DOUBLE: {
                        auto data_ptr = FlatVector::GetData<double>(vector);
                        cass_double_t double_val;
                        cass_value_get_double(value, &double_val);
                        data_ptr[row_count] = double_val;
                        break;
                    }
                    case LogicalTypeId::INTEGER: {
                        auto data_ptr = FlatVector::GetData<int32_t>(vector);
                        cass_int32_t int_val;
                        cass_value_get_int32(value, &int_val);
                        data_ptr[row_count] = int_val;
                        break;
                    }
                    case LogicalTypeId::BIGINT: {
                        auto data_ptr = FlatVector::GetData<int64_t>(vector);
                        cass_int64_t bigint_val;
                        cass_value_get_int64(value, &bigint_val);
                        data_ptr[row_count] = bigint_val;
                        break;
                    }
                    case LogicalTypeId::BOOLEAN: {
                        auto data_ptr = FlatVector::GetData<bool>(vector);
                        cass_bool_t bool_val;
                        cass_value_get_bool(value, &bool_val);
                        data_ptr[row_count] = bool_val;
                        break;
                    }
                    case LogicalTypeId::FLOAT: {
                        auto data_ptr = FlatVector::GetData<float>(vector);
                        cass_float_t float_val;
                        cass_value_get_float(value, &float_val);
                        data_ptr[row_count] = float_val;
                        break;
                    }
                    case LogicalTypeId::SMALLINT: {
                        auto data_ptr = FlatVector::GetData<int16_t>(vector);
                        cass_int16_t smallint_val;
                        cass_value_get_int16(value, &smallint_val);
                        data_ptr[row_count] = smallint_val;
                        break;
                    }
                    case LogicalTypeId::TINYINT: {
                        auto data_ptr = FlatVector::GetData<int8_t>(vector);
                        cass_int8_t tinyint_val;
                        cass_value_get_int8(value, &tinyint_val);
                        data_ptr[row_count] = tinyint_val;
                        break;
                    }
                    case LogicalTypeId::DATE: {
                        auto data_ptr = FlatVector::GetData<date_t>(vector);
                        cass_uint32_t date_val;
                        cass_value_get_uint32(value, &date_val);
                        // Cassandra DATE is days since epoch (1970-01-01)
                        data_ptr[row_count] = date_t(date_val);
                        break;
                    }
                    case LogicalTypeId::TIME: {
                        auto data_ptr = FlatVector::GetData<dtime_t>(vector);
                        cass_int64_t time_val;
                        cass_value_get_int64(value, &time_val);
                        // Cassandra TIME is nanoseconds since midnight
                        data_ptr[row_count] = dtime_t(time_val / 1000);  // Convert to microseconds
                        break;
                    }
                    case LogicalTypeId::BLOB: {
                        auto data_ptr = FlatVector::GetData<string_t>(vector);
                        const cass_byte_t* bytes;
                        size_t bytes_size;
                        cass_value_get_bytes(value, &bytes, &bytes_size);
                        data_ptr[row_count] = StringVector::AddString(vector, (const char*)bytes, bytes_size);
                        break;
                    }
                    case LogicalTypeId::VARCHAR:
                    default: {
                        auto data_ptr = FlatVector::GetData<string_t>(vector);
                        string string_val;
                        
                        switch (value_type) {
                            case CASS_VALUE_TYPE_ASCII:
                            case CASS_VALUE_TYPE_TEXT:
                            case CASS_VALUE_TYPE_VARCHAR: {
                                const char* str_val;
                                size_t str_len;
                                cass_value_get_string(value, &str_val, &str_len);
                                string_val = string(str_val, str_len);
                                break;
                            }
                            case CASS_VALUE_TYPE_UUID:
                            case CASS_VALUE_TYPE_TIMEUUID: {
                                CassUuid uuid_val;
                                cass_value_get_uuid(value, &uuid_val);
                                char uuid_str[CASS_UUID_STRING_LENGTH];
                                cass_uuid_string(uuid_val, uuid_str);
                                string_val = string(uuid_str);
                                break;
                            }
                            case CASS_VALUE_TYPE_MAP: {
                                string_val = "{";
                                CassIterator* map_iterator = cass_iterator_from_map(value);
                                bool first = true;
                                while (cass_iterator_next(map_iterator)) {
                                    if (!first) string_val += ", ";
                                    first = false;
                                    
                                    const CassValue* key = cass_iterator_get_map_key(map_iterator);
                                    const CassValue* val = cass_iterator_get_map_value(map_iterator);
                                    
                                    const char* key_str;
                                    size_t key_len;
                                    cass_value_get_string(key, &key_str, &key_len);
                                    
                                    const char* val_str;
                                    size_t val_len;
                                    cass_value_get_string(val, &val_str, &val_len);
                                    
                                    string_val += "'" + string(key_str, key_len) + "': '" + string(val_str, val_len) + "'";
                                }
                                string_val += "}";
                                cass_iterator_free(map_iterator);
                                break;
                            }
                            case CASS_VALUE_TYPE_BOOLEAN: {
                                cass_bool_t bool_val;
                                cass_value_get_bool(value, &bool_val);
                                string_val = bool_val ? "true" : "false";
                                break;
                            }
                            case CASS_VALUE_TYPE_LIST: {
                                string_val = "[";
                                CassIterator* list_iterator = cass_iterator_from_collection(value);
                                bool first = true;
                                while (cass_iterator_next(list_iterator)) {
                                    if (!first) string_val += ", ";
                                    first = false;
                                    
                                    const CassValue* item = cass_iterator_get_value(list_iterator);
                                    const char* item_str;
                                    size_t item_len;
                                    cass_value_get_string(item, &item_str, &item_len);
                                    string_val += "'" + string(item_str, item_len) + "'";
                                }
                                string_val += "]";
                                cass_iterator_free(list_iterator);
                                break;
                            }
                            case CASS_VALUE_TYPE_INT: {
                                cass_int32_t int_val;
                                cass_value_get_int32(value, &int_val);
                                string_val = std::to_string(int_val);
                                break;
                            }
                            case CASS_VALUE_TYPE_DOUBLE: {
                                cass_double_t double_val;
                                cass_value_get_double(value, &double_val);
                                string_val = std::to_string(double_val);
                                break;
                            }
                            case CASS_VALUE_TYPE_BIGINT: {
                                cass_int64_t bigint_val;
                                cass_value_get_int64(value, &bigint_val);
                                string_val = std::to_string(bigint_val);
                                break;
                            }
                            case CASS_VALUE_TYPE_FLOAT: {
                                cass_float_t float_val;
                                cass_value_get_float(value, &float_val);
                                string_val = std::to_string(float_val);
                                break;
                            }
                            case CASS_VALUE_TYPE_TINY_INT: {
                                cass_int8_t tiny_val;
                                cass_value_get_int8(value, &tiny_val);
                                string_val = std::to_string(tiny_val);
                                break;
                            }
                            case CASS_VALUE_TYPE_SMALL_INT: {
                                cass_int16_t small_val;
                                cass_value_get_int16(value, &small_val);
                                string_val = std::to_string(small_val);
                                break;
                            }
                            case CASS_VALUE_TYPE_BLOB: {
                                const cass_byte_t* blob_data;
                                size_t blob_size;
                                cass_value_get_bytes(value, &blob_data, &blob_size);
                                string_val = "blob(";
                                for (size_t i = 0; i < std::min(blob_size, (size_t)8); i++) {
                                    if (i > 0) string_val += " ";
                                    char hex[3];
                                    snprintf(hex, sizeof(hex), "%02x", blob_data[i]);
                                    string_val += hex;
                                }
                                if (blob_size > 8) string_val += "...";
                                string_val += ")";
                                break;
                            }
                            case CASS_VALUE_TYPE_VARINT: {
                                const cass_byte_t* varint_data;
                                size_t varint_size;
                                cass_value_get_bytes(value, &varint_data, &varint_size);
                                string_val = cassandra_decimal_to_string(varint_data, varint_size, 0);
                                break;
                            }
                            case CASS_VALUE_TYPE_DECIMAL: {
                                const cass_byte_t* decimal_data;
                                size_t decimal_size;
                                cass_int32_t scale;
                                cass_value_get_decimal(value, &decimal_data, &decimal_size, &scale);
                                string_val = cassandra_decimal_to_string(decimal_data, decimal_size, scale);
                                break;
                            }
                            case CASS_VALUE_TYPE_DATE: {
                                cass_uint32_t date_val;
                                cass_value_get_uint32(value, &date_val);
                                string_val = "date(" + std::to_string(date_val) + ")";
                                break;
                            }
                            case CASS_VALUE_TYPE_TIME: {
                                cass_int64_t time_val;
                                cass_value_get_int64(value, &time_val);
                                string_val = "time(" + std::to_string(time_val) + ")";
                                break;
                            }
                            case CASS_VALUE_TYPE_INET: {
                                CassInet inet_val;
                                cass_value_get_inet(value, &inet_val);
                                char inet_str[CASS_INET_STRING_LENGTH];
                                cass_inet_string(inet_val, inet_str);
                                string_val = string(inet_str);
                                break;
                            }
                            case CASS_VALUE_TYPE_TIMESTAMP: {
                                cass_int64_t timestamp_ms;
                                cass_value_get_int64(value, &timestamp_ms);
                                time_t time_sec = timestamp_ms / 1000;
                                int ms_part = timestamp_ms % 1000;
                                struct tm* utc_tm = gmtime(&time_sec);
                                char timestamp_str[64];
                                snprintf(timestamp_str, sizeof(timestamp_str), "%04d-%02d-%02d %02d:%02d:%02d.%03d000+0000",
                                       utc_tm->tm_year + 1900, utc_tm->tm_mon + 1, utc_tm->tm_mday,
                                       utc_tm->tm_hour, utc_tm->tm_min, utc_tm->tm_sec, ms_part);
                                string_val = string(timestamp_str);
                                break;
                            }
                            default:
                                if (cass_value_is_null(value)) {
                                    string_val = "";
                                } else {
                                    string_val = "<unknown_type:" + std::to_string(static_cast<int>(value_type)) + ">";
                                }
                                break;
                        }
                        
                        data_ptr[row_count] = StringVector::AddString(vector, string_val);
                        break;
                    }
            }
        }
        
        row_count++;
    }
    
    if (row_count == 0) {
        gstate.finished = true;
    }
    
    output.SetCardinality(row_count);
}

CassandraScanFunction::CassandraScanFunction() 
    : TableFunction("cassandra_scan", {LogicalType::VARCHAR}, CassandraScanExecute, CassandraScanBind, 
                    CassandraScanInitGlobal, nullptr) {
    
    named_parameters["contact_points"] = LogicalType::VARCHAR;
    named_parameters["host"] = LogicalType::VARCHAR;
    named_parameters["port"] = LogicalType::INTEGER;
    named_parameters["username"] = LogicalType::VARCHAR;
    named_parameters["password"] = LogicalType::VARCHAR;
    named_parameters["ssl"] = LogicalType::BOOLEAN;
    named_parameters["use_ssl"] = LogicalType::BOOLEAN;
    named_parameters["certfile"] = LogicalType::VARCHAR;
    named_parameters["userkey"] = LogicalType::VARCHAR;
    named_parameters["usercert"] = LogicalType::VARCHAR;
    named_parameters["client_id"] = LogicalType::VARCHAR;     // Astra client ID
    named_parameters["client_secret"] = LogicalType::VARCHAR; // Astra client secret
    named_parameters["astra_host"] = LogicalType::VARCHAR;    // Astra host
    named_parameters["astra_port"] = LogicalType::INTEGER;    // Astra port
    named_parameters["astra_dc"] = LogicalType::VARCHAR;      // Astra datacenter
    named_parameters["astra_ca_cert"] = LogicalType::VARCHAR; // Astra CA cert
    named_parameters["astra_client_cert"] = LogicalType::VARCHAR; // Astra client cert
    named_parameters["astra_client_key"] = LogicalType::VARCHAR;  // Astra client key
    named_parameters["astra_ca_cert_b64"] = LogicalType::VARCHAR; // Base64 encoded Astra CA cert
    named_parameters["astra_client_cert_b64"] = LogicalType::VARCHAR; // Base64 encoded Astra client cert
    named_parameters["astra_client_key_b64"] = LogicalType::VARCHAR;  // Base64 encoded Astra client key
    named_parameters["certfile_b64"] = LogicalType::VARCHAR; // Base64 encoded SSL CA cert
    named_parameters["usercert_b64"] = LogicalType::VARCHAR; // Base64 encoded SSL user cert
    named_parameters["userkey_b64"] = LogicalType::VARCHAR;  // Base64 encoded SSL private key
}

// Custom query function implementation
static unique_ptr<FunctionData> CassandraQueryBind(ClientContext &context, TableFunctionBindInput &input,
                                                    vector<LogicalType> &return_types, vector<string> &names) {
    auto bind_data = make_uniq<CassandraScanBindData>();
    
    if (input.inputs.empty()) {
        throw BinderException("cassandra_query requires a CQL query string");
    }
    
    auto query = StringValue::Get(input.inputs[0]);
    bind_data->filter_condition = query; // Store the custom query
    
    // Set default configuration
    bind_data->config = CassandraConfig();
    
    // Parse named parameters for connection
    for (auto &kv : input.named_parameters) {
        auto lower_key = StringUtil::Lower(kv.first);
        if (lower_key == "contact_points" || lower_key == "host") {
            bind_data->config.contact_points = StringValue::Get(kv.second);
        } else if (lower_key == "port") {
            bind_data->config.port = IntegerValue::Get(kv.second);
        } else if (lower_key == "username") {
            bind_data->config.username = StringValue::Get(kv.second);
        } else if (lower_key == "password") {
            bind_data->config.password = StringValue::Get(kv.second);
        } else if (lower_key == "ssl" || lower_key == "use_ssl") {
            bind_data->config.use_ssl = BooleanValue::Get(kv.second);
        } else if (lower_key == "certfile") {
            bind_data->config.cert_file_hex = StringValue::Get(kv.second);
        } else if (lower_key == "usercert") {
            bind_data->config.user_cert_hex = StringValue::Get(kv.second);
        } else if (lower_key == "userkey") {
            bind_data->config.user_key_hex = StringValue::Get(kv.second);
        } else if (lower_key == "client_id") {
            bind_data->config.client_id = StringValue::Get(kv.second);
            bind_data->config.use_astra = true;
        } else if (lower_key == "client_secret") {
            bind_data->config.client_secret = StringValue::Get(kv.second);
            bind_data->config.use_astra = true;
        } else if (lower_key == "astra_host") {
            bind_data->config.astra_host = StringValue::Get(kv.second);
        } else if (lower_key == "astra_port") {
            bind_data->config.astra_port = IntegerValue::Get(kv.second);
        } else if (lower_key == "astra_dc") {
            bind_data->config.astra_dc = StringValue::Get(kv.second);
        } else if (lower_key == "astra_ca_cert") {
            bind_data->config.astra_ca_cert = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_cert") {
            bind_data->config.astra_client_cert = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_key") {
            bind_data->config.astra_client_key = StringValue::Get(kv.second);
        } else if (lower_key == "astra_ca_cert_b64") {
            bind_data->config.astra_ca_cert_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_cert_b64") {
            bind_data->config.astra_client_cert_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "astra_client_key_b64") {
            bind_data->config.astra_client_key_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "certfile_b64") {
            bind_data->config.certfile_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "usercert_b64") {
            bind_data->config.usercert_b64 = StringValue::Get(kv.second);
        } else if (lower_key == "userkey_b64") {
            bind_data->config.userkey_b64 = StringValue::Get(kv.second);
        }
    }
    
    // For custom queries, execute to get schema
    // Create or reuse connection during bind phase
    try {
        shared_ptr<CassandraClient> client;
        if (bind_data->reused_connection) {
            // Use existing connection (e.g., from ATTACH catalog)
            client = bind_data->reused_connection;
        } else {
            // Create new connection for direct function calls
            bind_data->reused_connection = make_shared_ptr<CassandraClient>(bind_data->config);
            client = bind_data->reused_connection;
        }
        auto session = client->GetSession();
        CassStatement* statement = cass_statement_new(query.c_str(), 0);
        CassFuture* result_future = cass_session_execute(session, statement);
        
        if (cass_future_error_code(result_future) == CASS_OK) {
            const CassResult* result = cass_future_get_result(result_future);
            size_t column_count = cass_result_column_count(result);
            
            for (size_t i = 0; i < column_count; i++) {
                const char* column_name;
                size_t name_length;
                cass_result_column_name(result, i, &column_name, &name_length);
                CassValueType column_type = cass_result_column_type(result, i);
                
                string col_name(column_name, name_length);
                names.push_back(col_name);
                
                // Map types properly - use CORRECT types for binding
                LogicalType duckdb_type;
                switch (column_type) {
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
                
                return_types.push_back(duckdb_type);
            }
            
            cass_result_free(result);
        }
        
        cass_future_free(result_future);
        cass_statement_free(statement);
        
    } catch (const std::exception& e) {
        throw BinderException("Failed to execute CQL query '%s': %s", 
                            query.c_str(), e.what());
    }
    
    // Ensure we have at least one column
    if (names.empty()) {
        throw BinderException("CQL query '%s' failed", 
                            query.c_str());
    }
    
    return std::move(bind_data);
}

static unique_ptr<GlobalTableFunctionState> CassandraQueryInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
    auto bind_data = input.bind_data->Cast<CassandraScanBindData>();
    auto result = make_uniq<CassandraScanGlobalState>();
    
    // Reuse connection from bind phase
    if (bind_data.reused_connection) {
        result->client = bind_data.reused_connection;
    } else {
        result->client = make_shared_ptr<CassandraClient>(bind_data.config);
    }
    
    // Execute the custom CQL query
    string query = bind_data.filter_condition;
    
    auto session = result->client->GetSession();
    CassStatement* statement = cass_statement_new(query.c_str(), 0);
    CassFuture* query_future = cass_session_execute(session, statement);
    
    if (cass_future_error_code(query_future) == CASS_OK) {
        result->result = cass_future_get_result(query_future);
        result->result_iterator = cass_iterator_from_result(result->result);
        result->finished = false;
    } else {
        result->finished = true;
    }
    
    cass_future_free(query_future);
    cass_statement_free(statement);
    
    return std::move(result);
}

CassandraQueryFunction::CassandraQueryFunction()
    : TableFunction("cassandra_query", {LogicalType::VARCHAR}, CassandraScanExecute, CassandraQueryBind,
                    CassandraQueryInitGlobal, nullptr) {
    
    named_parameters["contact_points"] = LogicalType::VARCHAR;
    named_parameters["host"] = LogicalType::VARCHAR;
    named_parameters["port"] = LogicalType::INTEGER;
    named_parameters["username"] = LogicalType::VARCHAR;
    named_parameters["password"] = LogicalType::VARCHAR;
    named_parameters["ssl"] = LogicalType::BOOLEAN;
    named_parameters["use_ssl"] = LogicalType::BOOLEAN;
    named_parameters["certfile"] = LogicalType::VARCHAR;
    named_parameters["userkey"] = LogicalType::VARCHAR;
    named_parameters["usercert"] = LogicalType::VARCHAR;
    named_parameters["client_id"] = LogicalType::VARCHAR;     // Astra client ID
    named_parameters["client_secret"] = LogicalType::VARCHAR; // Astra client secret
    named_parameters["astra_host"] = LogicalType::VARCHAR;    // Astra host
    named_parameters["astra_port"] = LogicalType::INTEGER;    // Astra port
    named_parameters["astra_dc"] = LogicalType::VARCHAR;      // Astra datacenter
    named_parameters["astra_ca_cert"] = LogicalType::VARCHAR; // Astra CA cert
    named_parameters["astra_client_cert"] = LogicalType::VARCHAR; // Astra client cert
    named_parameters["astra_client_key"] = LogicalType::VARCHAR;  // Astra client key
    named_parameters["astra_ca_cert_b64"] = LogicalType::VARCHAR; // Base64 encoded Astra CA cert
    named_parameters["astra_client_cert_b64"] = LogicalType::VARCHAR; // Base64 encoded Astra client cert
    named_parameters["astra_client_key_b64"] = LogicalType::VARCHAR;  // Base64 encoded Astra client key
    named_parameters["certfile_b64"] = LogicalType::VARCHAR; // Base64 encoded SSL CA cert
    named_parameters["usercert_b64"] = LogicalType::VARCHAR; // Base64 encoded SSL user cert
    named_parameters["userkey_b64"] = LogicalType::VARCHAR;  // Base64 encoded SSL private key
}

} // namespace cassandra
} // namespace duckdb