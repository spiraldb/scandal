// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "data.hpp"
#include "error.hpp"
#include "vortex_duckdb.h"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/geometry_crs.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include <cstring>
#include <new>
#include <string>

using namespace duckdb;

extern "C" char *duckdb_vx_value_to_string(duckdb_value value) {
    if (!value) {
        return nullptr;
    }

    try {
        // Cast the value to DuckDB's internal Value type
        auto *ddb_value = reinterpret_cast<Value *>(value);

        if (!ddb_value) {
            return nullptr;
        }

        // Use the ToString method to get the string representation
        std::string str_value = ddb_value->ToString();

        size_t str_len = str_value.length() + 1;
        char *result = static_cast<char *>(duckdb_malloc(str_len));
        if (!result) {
            return nullptr;
        }

        // Copy the string and null terminate
        std::memcpy(result, str_value.c_str(), str_len);
        return result;

    } catch (...) {
        return nullptr;
    }
}

CData::CData(void *data_ptr, duckdb_delete_callback_t callback) : data(data_ptr), delete_callback(callback) {
}

CData::~CData() {
    if (data && delete_callback) {
        delete_callback(data);
    }
    data = nullptr;
    delete_callback = nullptr;
}

void *CData::DataPtr() const {
    return data;
}

extern "C" duckdb_vx_data duckdb_vx_data_create(void *data, duckdb_delete_callback_t delete_callback) {
    return reinterpret_cast<duckdb_vx_data>(new CData(data, delete_callback));
}

extern "C" const char *duckdb_data_chunk_to_string(duckdb_data_chunk chunk, duckdb_vx_error *err) {
    char *result = nullptr;
    TryWrap(err, [&]() {
        auto dchunk = reinterpret_cast<DataChunk *>(chunk);
        auto str = dchunk->ToString();
        auto allocated = static_cast<char *>(duckdb_malloc(str.size() + 1));
        if (allocated == nullptr) {
            throw std::bad_alloc();
        }
        memcpy(allocated, str.c_str(), str.size() + 1);
        result = allocated;
    });
    return result;
}

extern "C" duckdb_state duckdb_data_chunk_verify(duckdb_data_chunk chunk, duckdb_vx_error *err) {
    return TryWrap(err, [&]() {
        auto dchunk = reinterpret_cast<DataChunk *>(chunk);
        dchunk->Verify();
    });
}

struct duckdb_vx_error_ {
    std::string message;
    ExceptionType type;
};

extern "C" duckdb_vx_error duckdb_vx_error_create(const char *message, size_t len, uint8_t type) {
    return new duckdb_vx_error_ {std::string(message, len), static_cast<ExceptionType>(type)};
}

extern "C" const char *duckdb_vx_error_value(duckdb_vx_error err) {
    return err->message.c_str();
}

extern "C" uint8_t duckdb_vx_error_type(duckdb_vx_error err) {
    return static_cast<uint8_t>(err->type);
}

extern "C" void duckdb_vx_error_free(duckdb_vx_error err) {
    delete err;
}

std::string IntoErrString(duckdb_vx_error error) {
    if (!error) return {};
    auto value = std::move(*error);
    delete error;
    if (value.type != ExceptionType::INVALID) ErrorData(value.type, value.message).Throw();
    return std::move(value.message);
}

duckdb_state SetError(duckdb_vx_error *error_out, std::string_view message) {
    D_ASSERT(error_out != nullptr && "SetError called with null error_out");
    *error_out = duckdb_vx_error_create(message.data(), message.size(), 0);
    return DuckDBError;
}

extern "C" duckdb_logical_type duckdb_vx_logical_type_copy(duckdb_logical_type ty) {
    D_ASSERT(ty);
    auto *src = reinterpret_cast<LogicalType *>(ty);
    auto copy = make_uniq<LogicalType>(*src);
    return reinterpret_cast<duckdb_logical_type>(copy.release());
}

extern "C" char *duckdb_vx_logical_type_stringify(duckdb_logical_type c_type) {
    auto type = reinterpret_cast<LogicalType *>(c_type);
    auto str = type->ToString();
    auto result = static_cast<char *>(duckdb_malloc(str.size() + 1));
    memcpy(result, str.c_str(), str.size() + 1);
    return result;
}

extern "C" duckdb_logical_type duckdb_vx_create_geometry(const char *crs) {
    D_ASSERT(crs);
    auto geom = (*crs == '\0') ? LogicalType::GEOMETRY() : LogicalType::GEOMETRY(std::string(crs));
    auto copy = make_uniq<LogicalType>(std::move(geom));
    return reinterpret_cast<duckdb_logical_type>(copy.release());
}

using Buffer = buffer_ptr<DictionaryEntry>;
struct ReusableDict {
    Buffer buffer;
    ReusableDict(Buffer buffer) : buffer(std::move(buffer)) {
    }
};

extern "C" duckdb_vx_reusable_dict
duckdb_vx_reusable_dict_create(duckdb_logical_type ffi_type, idx_t size, duckdb_vx_error *error_out) {
    duckdb_vx_reusable_dict result = nullptr;
    TryWrap(error_out, [&]() {
        const LogicalType &type = *reinterpret_cast<LogicalType *>(ffi_type);
        auto buffer = DictionaryVector::CreateReusableDictionary(type, size);
        auto ptr = std::make_unique<ReusableDict>(std::move(buffer));
        result = reinterpret_cast<duckdb_vx_reusable_dict>(ptr.release());
    });
    return result;
}

extern "C" void duckdb_vx_reusable_dict_destroy(duckdb_vx_reusable_dict *dict) {
    if (dict && *dict) {
        delete reinterpret_cast<ReusableDict *>(*dict);
    }
}

extern "C" duckdb_vx_reusable_dict duckdb_vx_reusable_dict_clone(duckdb_vx_reusable_dict dict) {
    ReusableDict *wrapper = reinterpret_cast<ReusableDict *>(dict);
    auto ptr = std::make_unique<ReusableDict>(wrapper->buffer);
    return reinterpret_cast<duckdb_vx_reusable_dict>(ptr.release());
}

extern "C" void duckdb_vx_reusable_dict_set_vector(duckdb_vx_reusable_dict reusable,
                                                   duckdb_vector *out_vector) {
    auto *wrapper = reinterpret_cast<ReusableDict *>(reusable);
    *out_vector = reinterpret_cast<duckdb_vector>(&wrapper->buffer->data);
}

extern "C" duckdb_state duckdb_vx_vector_dictionary_reusable(duckdb_vector ffi_vector,
                                                             duckdb_vx_reusable_dict reusable,
                                                             duckdb_selection_vector ffi_sel_vec,
                                                             idx_t sel_count,
                                                             duckdb_vx_error *error_out) {
    return TryWrap(error_out, [&]() {
        auto vector = reinterpret_cast<Vector *>(ffi_vector);
        auto *wrapper = reinterpret_cast<ReusableDict *>(reusable);
        auto sel_vec = reinterpret_cast<SelectionVector *>(ffi_sel_vec);
        vector->Dictionary(wrapper->buffer, *sel_vec, sel_count);
    });
}

extern "C" duckdb_value duckdb_vx_value_create_null(duckdb_logical_type ty) {
    const auto logical_type = reinterpret_cast<LogicalType *>(ty);
    auto value = make_uniq<Value>(*logical_type);
    return reinterpret_cast<duckdb_value>(value.release());
}

extern "C" duckdb_value duckdb_vx_value_create_geometry(const uint8_t *wkb, idx_t len, const char *crs) {
    const auto bytes = reinterpret_cast<const_data_ptr_t>(wkb);
    auto value = (crs == nullptr || *crs == '\0')
                     ? Value::GEOMETRY(bytes, len)
                     : Value::GEOMETRY(bytes, len, CoordinateReferenceSystem(std::string(crs)));
    auto owned = make_uniq<Value>(std::move(value));
    return reinterpret_cast<duckdb_value>(owned.release());
}

extern "C" duckdb_blob duckdb_vx_value_get_bytes(duckdb_value value) {
    if (value == nullptr) {
        return {nullptr, 0};
    }
    const auto val = reinterpret_cast<Value *>(value);
    if (val->type().id() != LogicalTypeId::GEOMETRY && val->type().id() != LogicalTypeId::VARCHAR) {
        return {nullptr, 0};
    }
    const auto &str = StringValue::Get(*val);
    const auto size = str.size();
    auto buf = reinterpret_cast<void *>(duckdb_malloc(size));
    if (size > 0) {
        memcpy(buf, str.c_str(), size);
    }
    return {buf, size};
}

extern "C" idx_t duckdb_vx_value_get_array_size(duckdb_value value) {
    if (value == nullptr) {
        return 0;
    }
    const auto val = reinterpret_cast<Value *>(value);
    if (val->type().id() != LogicalTypeId::ARRAY || val->IsNull()) {
        return 0;
    }
    return ArrayValue::GetChildren(*val).size();
}

extern "C" duckdb_value duckdb_vx_value_get_array_child(duckdb_value value, idx_t index) {
    if (value == nullptr) {
        return nullptr;
    }
    const auto val = reinterpret_cast<Value *>(value);
    if (val->type().id() != LogicalTypeId::ARRAY || val->IsNull()) {
        return nullptr;
    }
    const auto &children = ArrayValue::GetChildren(*val);
    if (index >= children.size()) {
        return nullptr;
    }
    auto child = make_uniq<Value>(children[index]);
    return reinterpret_cast<duckdb_value>(child.release());
}
