// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "table_filter.h"
#include "join_filter.hpp"
#include <atomic>
#include <limits>
#include <mutex>

#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/conjunction_filter.hpp"
#include "duckdb/planner/filter/dynamic_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/filter/optional_filter.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/struct_filter.hpp"
#include "duckdb/planner/filter/in_filter.hpp"

using namespace duckdb;

// The C discriminants cross the FFI as a Rust enum. DuckDB leaves 11 unused.
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_CONSTANT_COMPARISON ==
              static_cast<unsigned>(TableFilterType::LEGACY_CONSTANT_COMPARISON));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_IS_NULL ==
              static_cast<unsigned>(TableFilterType::LEGACY_IS_NULL));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_IS_NOT_NULL ==
              static_cast<unsigned>(TableFilterType::LEGACY_IS_NOT_NULL));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_CONJUNCTION_OR ==
              static_cast<unsigned>(TableFilterType::LEGACY_CONJUNCTION_OR));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_CONJUNCTION_AND ==
              static_cast<unsigned>(TableFilterType::LEGACY_CONJUNCTION_AND));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_STRUCT_EXTRACT ==
              static_cast<unsigned>(TableFilterType::LEGACY_STRUCT_EXTRACT));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_OPTIONAL_FILTER ==
              static_cast<unsigned>(TableFilterType::LEGACY_OPTIONAL_FILTER));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_IN_FILTER ==
              static_cast<unsigned>(TableFilterType::LEGACY_IN_FILTER));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_DYNAMIC_FILTER ==
              static_cast<unsigned>(TableFilterType::LEGACY_DYNAMIC_FILTER));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_EXPRESSION_FILTER ==
              static_cast<unsigned>(TableFilterType::EXPRESSION_FILTER));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_BLOOM_FILTER ==
              static_cast<unsigned>(TableFilterType::LEGACY_BLOOM_FILTER));
static_assert(DUCKDB_VX_TABLE_FILTER_TYPE_PREFIX_RANGE_FILTER ==
              static_cast<unsigned>(TableFilterType::LEGACY_PREFIX_RANGE_FILTER));

extern "C" duckdb_vx_expr duckdb_vx_multi_filter(duckdb_vx_table_filter_set filters, size_t i, size_t *count) {
    auto &multi = reinterpret_cast<TableFilterSet *>(filters)->GetMultiColumnFilters();
    if (i >= multi.size()) {
        return nullptr;
    }
    auto &filter = multi[i]->Cast<ExpressionFilter>();
    *count = filter.column_indexes.size();
    return reinterpret_cast<duckdb_vx_expr>(filter.expr.get());
}

extern "C" idx_t duckdb_vx_multi_column(duckdb_vx_table_filter_set filters, size_t i, size_t ref) {
    auto &multi = reinterpret_cast<TableFilterSet *>(filters)->GetMultiColumnFilters();
    return multi[i]->Cast<ExpressionFilter>().column_indexes[ref];
}

extern "C" idx_t duckdb_vx_ref_index(duckdb_vx_expr expr) {
    return reinterpret_cast<Expression *>(expr)->Cast<BoundReferenceExpression>().Index();
}

extern "C" idx_t duckdb_vx_table_filter_set_get(duckdb_vx_table_filter_set ffi_filter_set,
                                                size_t index,
                                                duckdb_vx_table_filter *table_filter_out) {
    TableFilterSet &filter_set = *reinterpret_cast<TableFilterSet *>(ffi_filter_set);
    if (filter_set.FilterCount() <= index) {
        *table_filter_out = nullptr;
        return 0;
    }
    auto it = filter_set.begin();
    for (size_t i = 0; i < index; ++i) {
        ++it;
    }
    auto &entry = *it;
    *table_filter_out = reinterpret_cast<duckdb_vx_table_filter>(&entry.Filter());
    return entry.GetIndex();
}

extern "C" idx_t duckdb_vx_table_filter_set_size(duckdb_vx_table_filter_set ffi_filter_set) {
    return reinterpret_cast<TableFilterSet *>(ffi_filter_set)->FilterCount();
}

extern "C" duckdb_vx_table_filter_type duckdb_vx_table_filter_get_type(duckdb_vx_table_filter ffi_filter) {
    auto filter = reinterpret_cast<TableFilter *>(ffi_filter);
    return static_cast<duckdb_vx_table_filter_type>(filter->filter_type);
}

extern "C" const char *duckdb_vx_table_filter_to_debug_string(duckdb_vx_table_filter ffi_filter) {
    auto filter = reinterpret_cast<TableFilter *>(ffi_filter);
    std::string str;
    if (filter->filter_type == TableFilterType::EXPRESSION_FILTER) {
        str = filter->Cast<ExpressionFilter>().DebugToString();
    } else {
        str = "TableFilter(type=" + std::to_string(static_cast<unsigned>(filter->filter_type)) + ")";
    }
    auto result = static_cast<char *>(duckdb_malloc(str.size() + 1));
    memcpy(result, str.c_str(), str.size() + 1);
    return result;
}

extern "C" void duckdb_vx_table_filter_get_constant(duckdb_vx_table_filter ffi_filter,
                                                    duckdb_vx_table_filter_constant *out) {
    if (!ffi_filter || !out) {
        return;
    }
    auto &filter = reinterpret_cast<TableFilter *>(ffi_filter)->Cast<LegacyConstantFilter>();
    out->value = reinterpret_cast<duckdb_value>(&filter.constant);
    out->comparison_type = static_cast<duckdb_vx_expr_type>(filter.comparison_type);
}

extern "C" void duckdb_vx_table_filter_get_conjunction_or(duckdb_vx_table_filter ffi_filter,
                                                          duckdb_vx_table_filter_conjunction *out) {
    if (!ffi_filter || !out) {
        return;
    }
    auto &filter = reinterpret_cast<TableFilter *>(ffi_filter)->Cast<LegacyConjunctionOrFilter>();
    out->children = reinterpret_cast<duckdb_vx_table_filter *>(filter.child_filters.data());
    out->children_count = filter.child_filters.size();
}

extern "C" void duckdb_vx_table_filter_get_conjunction_and(duckdb_vx_table_filter ffi_filter,
                                                           duckdb_vx_table_filter_conjunction *out) {
    if (!ffi_filter || !out) {
        return;
    }
    auto &filter = reinterpret_cast<TableFilter *>(ffi_filter)->Cast<LegacyConjunctionAndFilter>();
    out->children = reinterpret_cast<duckdb_vx_table_filter *>(filter.child_filters.data());
    out->children_count = filter.child_filters.size();
}

// Wrapper to hold the shared pointer for dynamic filter data.
namespace {
struct DynamicFilterDataWrapper {
    shared_ptr<DynamicFilterData> data;

    explicit DynamicFilterDataWrapper(shared_ptr<DynamicFilterData> d) : data(std::move(d)) {
    }
};
} // namespace

void populateDynamicFilter(shared_ptr<DynamicFilterData> &data, duckdb_vx_table_filter_dynamic *out) {
    if (!data) {
        return;
    }
    annotated_shared_lock<annotated_shared_mutex> lock(data->lock);
    auto wrapper = make_uniq<DynamicFilterDataWrapper>(data);
    out->data = reinterpret_cast<duckdb_vx_dynamic_filter_data>(wrapper.release());
    out->comparison_type = static_cast<duckdb_vx_expr_type>(data->comparison_type);
}

extern "C" void duckdb_vx_table_filter_get_dynamic(duckdb_vx_table_filter ffi,
                                                   duckdb_vx_table_filter_dynamic *out) {
    D_ASSERT(ffi);
    D_ASSERT(out);
    auto &filter = reinterpret_cast<TableFilter *>(ffi)->Cast<LegacyDynamicFilter>();
    populateDynamicFilter(filter.filter_data, out);
}

extern "C" void duckdb_vx_expr_get_bound_dynamic(duckdb_vx_expr ffi, duckdb_vx_table_filter_dynamic *out) {
    D_ASSERT(ffi);
    D_ASSERT(out);
    auto &expr = reinterpret_cast<Expression *>(ffi)->Cast<BoundFunctionExpression>();
    if (!expr.BindInfo() || expr.Function().GetName() != DynamicFilterScalarFun::NAME) {
        return;
    }
    auto &filter = expr.BindInfo()->Cast<DynamicFilterFunctionData>();
    populateDynamicFilter(filter.filter_data, out);
}

extern "C" void duckdb_vx_dynamic_filter_data_free(duckdb_vx_dynamic_filter_data *ffi_data) {
    if (!ffi_data || !*ffi_data) {
        return;
    }
    delete reinterpret_cast<DynamicFilterDataWrapper *>(*ffi_data);
    *ffi_data = nullptr;
}

extern "C" duckdb_value duckdb_vx_dynamic_filter_data_get_value(duckdb_vx_dynamic_filter_data ffi_data) {
    if (!ffi_data) {
        return nullptr;
    }
    auto data_wrapper = reinterpret_cast<DynamicFilterDataWrapper *>(ffi_data);
    if (!data_wrapper->data) {
        return nullptr;
    }

    // Hold the lock while accessing the filter data.
    annotated_shared_lock<annotated_shared_mutex> lock(data_wrapper->data->lock);

    if (!data_wrapper->data->initialized) {
        return nullptr;
    }

    // Return a heap allocated copy of the value.
    return reinterpret_cast<duckdb_value>(new Value(data_wrapper->data->constant));
}

extern "C" duckdb_vx_table_filter duckdb_vx_table_filter_get_optional(duckdb_vx_table_filter ffi_filter) {
    if (!ffi_filter) {
        return nullptr;
    }
    auto &filter = reinterpret_cast<TableFilter *>(ffi_filter)->Cast<LegacyOptionalFilter>();
    return reinterpret_cast<duckdb_vx_table_filter>(filter.child_filter.get());
}

extern "C" duckdb_vx_expr duckdb_vx_table_filter_get_expression(duckdb_vx_table_filter ffi_filter) {
    if (!ffi_filter) {
        return nullptr;
    }
    auto &filter = reinterpret_cast<TableFilter *>(ffi_filter)->Cast<ExpressionFilter>();
    return reinterpret_cast<duckdb_vx_expr>(filter.expr.get());
}

extern "C" void duckdb_vx_table_filter_get_struct_extract(duckdb_vx_table_filter ffi_filter,
                                                          duckdb_vx_table_filter_struct_extract *out) {
    if (!ffi_filter || !out) {
        return;
    }
    auto &filter = reinterpret_cast<TableFilter *>(ffi_filter)->Cast<LegacyStructFilter>();

    out->child_filter = reinterpret_cast<duckdb_vx_table_filter>(filter.child_filter.get());
    const std::string &child_name = filter.child_name.GetIdentifierName();
    out->child_name_len = child_name.size();
    out->child_name = const_cast<char *>(child_name.data());
}

extern "C" void duckdb_vx_table_filter_get_in_filter(duckdb_vx_table_filter ffi_filter,
                                                     duckdb_vx_table_filter_in_filter *out) {
    if (!ffi_filter || !out) {
        return;
    }
    auto &filter = reinterpret_cast<TableFilter *>(ffi_filter)->Cast<LegacyInFilter>();

    out->values_count = filter.values.size();
    out->values = reinterpret_cast<duckdb_vx_values_vec>(&filter.values);
}

extern "C" duckdb_value duckdb_vx_values_vec_get(duckdb_vx_values_vec ffi_vec, size_t idx) {
    if (!ffi_vec) {
        return nullptr;
    }
    auto vec = reinterpret_cast<vector<Value> *>(ffi_vec);
    if (idx >= vec->size()) {
        return nullptr;
    }
    return reinterpret_cast<duckdb_value>(&(*vec)[idx]);
}

thread_local JoinScope *JoinScope::active = nullptr;

// DuckDB can narrow the build key after inferring its domain from file
// statistics. Match only the built-in, order-preserving integer conversion.
static bool IsIntegerJoinCast(const BoundFunctionExpression &fn, const LogicalType &source,
                              const LogicalType &key) {
    const auto &args = fn.GetChildren();
    if (args.size() != 1 || !BoundCastExpression::IsCast(*args[0]) ||
        source != LogicalType::BIGINT || key != LogicalType::INTEGER || source.HasAlias() || key.HasAlias()) {
        return false;
    }
    const auto &cast = args[0]->Cast<BoundFunctionExpression>();
    if (!BoundCastExpression::HasValidBindData(cast) || !BoundCastExpression::IsTryCast(cast) ||
        cast.GetReturnType() != key || !DirectJoinKey(cast, source)) {
        return false;
    }
    CastFunctionSet defaults;
    GetCastFunctionInput input;
    return BoundCastExpression::GetBoundCast(cast).Equals(defaults.GetCastFunction(source, key, input));
}

extern "C" uint64_t duckdb_vx_bind_join_filter(duckdb_vx_expr expr, bool *drop_nulls, bool *supports_range) {
    auto scope = JoinScope::active;
    if (!scope || !scope->binding) {
        return 0;
    }
    try {
        auto child = reinterpret_cast<Expression *>(duckdb_vx_expr_get_bound_optional(expr));
        if (!child || child->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
            return 0;
        }
        auto &fn = child->Cast<BoundFunctionExpression>();
        auto &outer = reinterpret_cast<Expression *>(expr)->Cast<BoundFunctionExpression>();
        if (!fn.BindInfo() || outer.GetChildren().size() != 1) {
            return 0;
        }
        const auto &source = outer.GetChildren()[0]->GetReturnType();
        if (!DirectJoinKey(outer, source)) {
            return 0;
        }
        auto supports_key = [&](const LogicalType &key) {
            return source == key ? DirectJoinKey(fn, source) : IsIntegerJoinCast(fn, source, key);
        };
        static std::atomic<uint64_t> next {1};
        auto bind = [&](const auto &data, const PrefixRangeFilter *bitmap, shared_ptr<const BloomFilter> bloom) {
            auto id = next.fetch_add(1, std::memory_order_relaxed);
            scope->binding->push_back({id, bitmap, source, data.key_type, std::move(bloom)});
            *drop_nulls = data.filters_null_values;
            *supports_range = bitmap != nullptr;
            return id;
        };
        if (fn.Function().GetName() == PrefixRangeScalarFun::NAME) {
            auto &data = fn.BindInfo()->Cast<PrefixRangeFunctionData>();
            if (data.filter && data.filter->IsInitialized() && supports_key(data.key_type)) {
                return bind(data, data.filter.get(), nullptr);
            }
        } else if (fn.Function().GetName() == BloomFilterScalarFun::NAME) {
            auto &data = fn.BindInfo()->Cast<BloomFilterFunctionData>();
            if (data.filter && data.filter->IsSealed() && !source.HasAlias() &&
                !data.key_type.HasAlias() && supports_key(data.key_type)) {
                return bind(data, nullptr, data.filter);
            }
        }
        return 0;
    } catch (...) {
        return 0;
    }
}

extern "C" bool duckdb_vx_join_lookup(uint64_t id, const uint8_t *keys, const uint8_t *upper,
                                      size_t count, size_t width, uint8_t *out) {
    auto scope = JoinScope::active;
    if (!scope || !count || count > std::numeric_limits<sel_t>::max()) {
        return false;
    }
    try {
        for (const auto &filter : scope->filters) {
            if (filter.id != id || (width && GetTypeIdSize(filter.source.InternalType()) != width)) {
                continue;
            }
            if (upper && filter.bloom) {
                return false;
            }
            // An out-of-domain value (including a range endpoint) leaves
            // this optional lookup unavailable. The hash join checks every row.
            auto prepare = [&](Vector &input) {
                if (filter.source == filter.key) {
                    return true;
                }
                Vector converted(filter.key, count);
                string error;
                if (!VectorOperations::DefaultTryCast(input, converted, count, &error)) {
                    return false;
                }
                input.ReferenceAndSetType(converted);
                return true;
            };
            // Width zero passes the exported DuckDB vector, including validity.
            auto vector = width ? nullptr : reinterpret_cast<const Vector *>(keys);
            if (vector && (vector->GetType() != filter.source || upper)) {
                return false;
            }
            Vector input(filter.source, vector ? nullptr : const_cast<data_ptr_t>(keys), count);
            if (vector) {
                input.Reference(*vector);
            }
            if (!prepare(input)) {
                return false;
            }
            auto mark = [&](idx_t i) { out[i / 8] |= static_cast<uint8_t>(1U << (i % 8)); };
            if (upper) {
                Vector high(filter.source, const_cast<data_ptr_t>(upper), count);
                if (!prepare(high)) {
                    return false;
                }
                for (idx_t i = 0; i < count; i++) {
                    auto lo = input.GetValue(i);
                    auto hi = high.GetValue(i);
                    if (lo <= hi && filter.bitmap->LookupRange(lo, hi) == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
                        mark(i);
                    }
                }
            } else {
                SelectionVector selection(count);
                idx_t matches;
                if (filter.bloom) {
                    Vector hashes(LogicalType::HASH, count);
                    VectorOperations::Hash(input, hashes, count);
                    matches = filter.bloom->LookupHashes(hashes, selection, count);
                } else {
                    matches = filter.bitmap->LookupKeys(input, selection, count);
                }
                for (idx_t i = 0; i < matches; i++) {
                    mark(selection.get_index(i));
                }
            }
            return true;
        }
    } catch (...) {
        // The hash join always checks matches. An unavailable hint can be ignored.
    }
    return false;
}
