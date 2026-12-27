// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/grouped_aggregate.hpp"

#include <algorithm>

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "scan_state.hpp"
#include "table_function.hpp"

using enum LogicalOperatorType;

namespace duckdb {

LogicalGet *AggregateInput::Find(const LogicalOperator &parent) {
    if (parent.children.size() != 1) { return nullptr; }
    auto *op = parent.children[0].get();
    vector<const LogicalFilter *> filters;
    while (op->children.size() == 1) {
        if (op->type == LOGICAL_PROJECTION) {
            if (!projection) { projection = &op->Cast<LogicalProjection>(); }
        } else if (op->type == LOGICAL_LIMIT && filters.empty()) {
            const auto &cap = op->Cast<LogicalLimit>();
            if (cap.limit_val.Type() != LimitNodeType::CONSTANT_VALUE &&
                cap.limit_val.Type() != LimitNodeType::UNSET) { return nullptr; }
            if (cap.offset_val.Type() != LimitNodeType::CONSTANT_VALUE &&
                cap.offset_val.Type() != LimitNodeType::UNSET) { return nullptr; }
            const auto skip = cap.offset_val.Type() == LimitNodeType::UNSET ? 0 : cap.offset_val.GetConstantValue();
            const auto count = cap.limit_val.Type() == LimitNodeType::UNSET
                                   ? DConstants::INVALID_INDEX : cap.limit_val.GetConstantValue();
            const auto take = std::min(count, DConstants::INVALID_INDEX - skip);
            start = skip + std::min(start, take);
            end = skip + std::min(end, take);
        } else if (op->type == LOGICAL_FILTER && !start && end == DConstants::INVALID_INDEX) {
            filters.push_back(&op->Cast<LogicalFilter>());
        } else {
            return nullptr;
        }
        op = op->children[0].get();
    }
    if (op->type != LOGICAL_GET) {
        return nullptr;
    }
    LogicalGet &get = op->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || get.dynamic_filters ||
        get.ordinality_idx.IsValid() ||
        get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY ||
        get.extra_info.sample_options || get.row_group_order_options || get.table_filters.HasMultiColumnFilters()) {
        return nullptr;
    }
    for (auto *filter : filters) {
        const auto *input = filter->children[0].get();
        while (input->type == LOGICAL_FILTER) { input = input->children[0].get(); }
        const auto *proj = input->type == LOGICAL_PROJECTION ? &input->Cast<LogicalProjection>() : nullptr;
        for (const auto &predicate : filter->expressions) {
            auto copy = predicate->Copy();
            if (!InlineProjectionRefs(copy, proj, get)) { return nullptr; }
            predicates.push_back(std::move(copy));
        }
    }
    return &get;
}

// Keep the unscaled state until DuckDB's final division. Its decimal
// binder stores the power of ten as DOUBLE, even for the wide overload.
namespace {
struct MeanPartial {
    using STATE_TYPE = StructStateType<uint64_t, int64_t>;
    static constexpr const char *STATE_NAMES[] = {"count", "sum"};
    uint64_t count;
    int64_t sum;
};

// The rewrite proves every partial and every prefix fits signed 64 bits.
template <bool Mean>
struct MergePartial {
    using State = typename std::conditional<Mean, MeanPartial, uint64_t>::type;
    using Result = typename std::conditional<Mean, double, int64_t>::type;

    static void Add(State &s, uint64_t count, int64_t sum) {
        if constexpr (Mean) {
            s.count += count;
            s.sum = int64_t(uint64_t(s.sum) + uint64_t(sum));
        } else {
            s += count;
        }
    }

    template <class S, class OP>
    static void Combine(const S &src, S &dst, AggregateInputData &) {
        if constexpr (Mean) Add(dst, src.count, src.sum);
        else dst += src;
    }

    template <class R, class S>
    static void Finalize(S &s, R &result, AggregateFinalizeData &data) {
        if constexpr (Mean) {
            if (s.count == 0) data.ReturnNull();
            else result = double(s.sum) / double(s.count);
        } else {
            result = int64_t(s);
        }
    }

    template <class Visit>
    static void Read(Vector inputs[], Visit visit) {
        UnifiedVectorFormat counts, sums;
        inputs[Mean].ToUnifiedFormat(counts);
        if constexpr (Mean) inputs[0].ToUnifiedFormat(sums);
        visit([&](State &s, idx_t i) {
            const auto ci = counts.sel->get_index(i);
            if (!counts.validity.RowIsValid(ci)) return;
            auto n = UnifiedVectorFormat::GetData<uint64_t>(counts)[ci];
            if constexpr (Mean) {
                const auto si = sums.sel->get_index(i);
                if (sums.validity.RowIsValid(si) && n)
                    Add(s, n, UnifiedVectorFormat::GetData<int64_t>(sums)[si]);
            } else Add(s, n, 0);
        });
    }

    static void Update(Vector inputs[], AggregateInputData &, idx_t, Vector &states, idx_t count) {
        auto &counts = inputs[Mean];
        if (counts.GetVectorType() == VectorType::CONSTANT_VECTOR &&
            states.GetVectorType() == VectorType::FLAT_VECTOR && !ConstantVector::IsNull(counts)) {
            const auto n = *ConstantVector::GetData<uint64_t>(counts);
            if (!n) return;
            auto ptr = FlatVector::GetData<State *>(states);
            if constexpr (!Mean) {
                for (idx_t i = 0; i < count; ++i) *ptr[i] += n;
                return;
            } else if (inputs[0].GetVectorType() == VectorType::FLAT_VECTOR &&
                       !FlatVector::Validity(inputs[0]).CanHaveNull()) {
                auto sums = FlatVector::GetData<int64_t>(inputs[0]);
                for (idx_t i = 0; i < count; ++i) Add(*ptr[i], n, sums[i]);
                return;
            }
        }
        UnifiedVectorFormat addresses;
        states.ToUnifiedFormat(addresses);
        auto ptr = UnifiedVectorFormat::GetData<State *>(addresses);
        Read(inputs, [&](auto add) {
            for (idx_t i = 0; i < count; ++i) add(*ptr[addresses.sel->get_index(i)], i);
        });
    }

    static void Cluster(Vector inputs[], AggregateInputData &, idx_t, const ClusteredAggr &groups, idx_t) {
        Read(inputs, [&](auto add) {
            for (auto &run : groups.runs()) {
                auto &state = *reinterpret_cast<State *>(run.state);
                for (idx_t i = 0; i < run.count; ++i) add(state, run.sel ? run.sel[i] : i);
            }
        });
    }

    static AggregateFunction Function() {
        using A = AggregateFunction;
        vector<LogicalType> args;
        if constexpr (Mean) args.push_back(LogicalType::BIGINT);
        args.push_back(LogicalType::UBIGINT);
        A fn(Identifier(Mean ? "scandal_merge_avg" : "scandal_merge_count"), args,
             Mean ? LogicalType::DOUBLE : LogicalType::BIGINT,
             A::StateSize<State>, A::StateInitialize<State, MergePartial>, Update,
             A::StateCombine<State, MergePartial>, A::StateFinalize<State, Result, MergePartial>,
             FunctionNullHandling::SPECIAL_HANDLING, Cluster);
        A::WireStructStateType<State>(fn);
        return fn;
    }
};
} // namespace

void RegisterAverageFinalizer(DatabaseInstance &db) {
    ExtensionLoader loader(db, "scandal");
    loader.RegisterFunction(MergePartial<false>::Function());
    loader.RegisterFunction(MergePartial<true>::Function());
    loader.RegisterFunction(ScalarFunction(
        Identifier("scandal_finalize_avg"),
        vector<LogicalType>{LogicalType::ANY, LogicalType::UBIGINT, LogicalType::BOOLEAN},
        LogicalType::DOUBLE, [](DataChunk &args, ExpressionState &, Vector &result) {
            const auto &type = args.data[0].GetType();
            if (type.InternalType() != PhysicalType::INT128) {
                throw InvalidInputException("Expected a wide AVG sum");
            }
            const auto scale = type.id() == LogicalTypeId::DECIMAL ? DecimalType::GetScale(type) : 0;
            const double divisor = Hugeint::Cast<double>(Hugeint::POWERS_OF_TEN[scale]);
            TernaryExecutor::Execute<hugeint_t, uint64_t, bool, double>(
                args.data[0], args.data[1], args.data[2], result,
                [divisor](hugeint_t sum, uint64_t count, bool small) {
                    if (small) {
                        return static_cast<double>(Hugeint::Cast<int64_t>(sum)) / (count * divisor);
                    }
                    return static_cast<double>(Hugeint::Cast<long double>(sum) /
                                               (static_cast<long double>(count) * divisor));
                });
        }));
}

namespace {

unique_ptr<Expression> FinishAverage(ClientContext &context, const LogicalType &input,
                                     unique_ptr<Expression> sum, unique_ptr<Expression> count) {
    vector<unique_ptr<Expression>> args;
    const bool small = input.InternalType() == PhysicalType::INT16 || input.InternalType() == PhysicalType::INT8;
    if (input.id() == LogicalTypeId::DOUBLE || input.id() == LogicalTypeId::FLOAT) {
        args.push_back(std::move(sum));
        args.push_back(BoundCastExpression::AddCastToType(context, std::move(count), LogicalType::DOUBLE));
        return FunctionBinder(context).BindScalarFunction(DEFAULT_SCHEMA, "/", std::move(args), true);
    }
    args.push_back(std::move(sum));
    args.push_back(BoundCastExpression::AddCastToType(context, std::move(count), LogicalType::UBIGINT));
    args.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(small)));
    auto &entry = Catalog::GetEntry<ScalarFunctionCatalogEntry>(
        context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, Identifier("scandal_finalize_avg")));
    ErrorData error;
    auto result = FunctionBinder(context).BindScalarFunction(entry, std::move(args), error);
    if (!result) { error.Throw(); }
    return result;
}

unique_ptr<Expression> BindStructExtract(ClientContext &context,
                                         unique_ptr<Expression> struct_expr,
                                         const string &field_name) {
    auto &entry = Catalog::GetEntry<ScalarFunctionCatalogEntry>(
        context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, Identifier("struct_extract")));
    vector<unique_ptr<Expression>> args;
    args.push_back(std::move(struct_expr));
    args.push_back(make_uniq<BoundConstantExpression>(Value(field_name)));
    FunctionBinder binder(context);
    ErrorData error;
    auto result = binder.BindScalarFunction(entry, std::move(args), error);
    if (!result) {
        return nullptr;
    }
    return result;
}

unique_ptr<BoundAggregateExpression> BindBuiltinAgg(ClientContext &context,
                                                    const string &name,
                                                    vector<unique_ptr<Expression>> args,
                                                    unique_ptr<Expression> filter = nullptr,
                                                    AggregateType aggr_type = AggregateType::NON_DISTINCT) {
    auto &entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
        context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, Identifier(name)));
    vector<pair<Identifier, unique_ptr<Expression>>> named_args;
    named_args.reserve(args.size());
    for (auto &arg : args) {
        named_args.emplace_back(Identifier(), std::move(arg));
    }
    FunctionBinder binder(context);
    ErrorData error;
    return binder.BindAggregateFunction(entry, std::move(named_args), error, std::move(filter), aggr_type);
}

LogicalType PartialSumFieldType(const LogicalType &input_type) {
    switch (input_type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
        return LogicalType::BIGINT;
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
        return LogicalType::DOUBLE;
    default:
        return LogicalType::INVALID;
    }
}

enum class CombinerKind {
    DistinctCount,
    CountSum,
    Min,
    Max,
    SumV2,
    WideSum,
    DecimalSum,
    Mean,
    MeanWide,
};

struct PlannedAgg {
    CombinerKind kind;
    idx_t slot; // key index for DistinctCount, measure index otherwise
    LogicalType orig_return_type;
};

idx_t FindOrAddKey(vector<unique_ptr<Expression>> &keys, unique_ptr<Expression> candidate) {
    for (idx_t i = 0; i < keys.size(); i++) {
        if (keys[i]->Equals(*candidate)) {
            return i;
        }
    }
    const idx_t idx = keys.size();
    keys.push_back(std::move(candidate));
    return idx;
}

} // namespace

bool TryPushdownGroupedAggregate(ClientContext &context,
                                 Optimizer &optimizer,
                                 LogicalOperatorPtr &op,
                                 vector<BindingRemap> &remaps, bool before_split) {
    LogicalAggregate &agg = op->Cast<LogicalAggregate>();
    if (agg.grouping_sets.size() > 1 || !agg.grouping_functions.empty()) {
        return false;
    }
    if (agg.grouping_sets.size() == 1 && agg.grouping_sets[0].size() != agg.groups.size()) {
        return false;
    }
    if (agg.groups.empty() && agg.expressions.empty()) {
        return false;
    }
    const auto distinct = std::count_if(agg.expressions.begin(), agg.expressions.end(), [](const auto &expr) {
        return expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
               expr->template Cast<BoundAggregateExpression>().IsDistinct();
    });
    if (before_split && (!distinct || idx_t(distinct) == agg.expressions.size())) { return false; }
    AggregateInput input;
    auto *get = input.Find(agg);
    if (!get) { return false; }
    const auto *proj = input.projection;
    const bool is_ungrouped = agg.groups.empty();
    const bool scalar = is_ungrouped && !distinct;
    vector<unique_ptr<Expression>> keys;
    keys.reserve(agg.groups.size() + 1);
    for (const auto &g : agg.groups) {
        auto cloned = g->Copy();
        if (!InlineProjectionRefs(cloned, proj, *get)) {
            return false;
        }
        keys.push_back(std::move(cloned));
    }
    for (idx_t i = 0; i < agg.groups.size(); i++) {
        if (agg.groups[i]->GetReturnType() != keys[i]->GetReturnType()) {
            return false;
        }
    }

    vector<const char *> measure_kinds;
    vector<unique_ptr<Expression>> measure_exprs;
    vector<LogicalType> measure_types;
    vector<PlannedAgg> planned;
    planned.reserve(agg.expressions.size());
    bool needs_projection = false;

    for (const auto &expr : agg.expressions) {
        if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
            return false;
        }
        const auto &bound_aggr = expr->Cast<BoundAggregateExpression>();
        if (bound_aggr.GetFilter() != nullptr || bound_aggr.GetOrderBys() != nullptr ||
            bound_aggr.StateExportMode() != AggregateStateExportMode::NONE ||
            !IsBuiltinAggregate(bound_aggr)) {
            return false;
        }
        const Identifier &fname = bound_aggr.Function().GetName();

        if (bound_aggr.IsDistinct()) {
            if (fname != "count" || bound_aggr.GetChildren().size() != 1) {
                return false;
            }
            auto child = bound_aggr.GetChildren()[0]->Copy();
            if (!InlineProjectionRefs(child, proj, *get)) {
                return false;
            }
            const idx_t key_idx = FindOrAddKey(keys, std::move(child));
            planned.push_back({CombinerKind::DistinctCount, key_idx, bound_aggr.GetReturnType()});
            continue;
        }

        if (fname == "count_star") {
            if (!bound_aggr.GetChildren().empty()) {
                return false;
            }
            const idx_t m_idx = measure_kinds.size();
            measure_kinds.push_back("count_star");
            measure_exprs.push_back(nullptr);
            measure_types.push_back(LogicalType::UBIGINT);
            planned.push_back({CombinerKind::CountSum, m_idx, bound_aggr.GetReturnType()});
            needs_projection = true;
            continue;
        }

        if (bound_aggr.GetChildren().size() != 1) {
            return false;
        }
        auto child = bound_aggr.GetChildren()[0]->Copy();
        if (!InlineProjectionRefs(child, proj, *get)) {
            return false;
        }
        const LogicalType child_type = child->GetReturnType();

        if (child_type.id() == LogicalTypeId::DECIMAL &&
            (fname == "sum" || fname == "sum_no_overflow" || fname == "avg" || fname == "mean")) {
            const bool mean = fname == "avg" || fname == "mean";
            const auto slot = measure_kinds.size();
            const auto sum_type = LogicalType::DECIMAL(38, DecimalType::GetScale(child_type));
            if (!mean && bound_aggr.GetReturnType() != sum_type) {
                return false;
            }
            measure_kinds.push_back("decimal_sum");
            measure_types.push_back(sum_type);
            measure_exprs.push_back(std::move(child));
            if (mean) {
                measure_kinds.push_back("count");
                measure_types.push_back(LogicalType::UBIGINT);
                measure_exprs.push_back(measure_exprs[slot]->Copy());
                needs_projection = true;
            }
            planned.push_back({mean ? CombinerKind::MeanWide : CombinerKind::DecimalSum,
                               slot, bound_aggr.GetReturnType()});
        } else if (fname == "count") {
            const idx_t m_idx = measure_kinds.size();
            measure_kinds.push_back("count");
            measure_exprs.push_back(std::move(child));
            measure_types.push_back(LogicalType::UBIGINT);
            planned.push_back({CombinerKind::CountSum, m_idx, bound_aggr.GetReturnType()});
            needs_projection = true;
        } else if (fname == "min") {
            if (child_type.id() == LogicalTypeId::FLOAT || child_type.id() == LogicalTypeId::DOUBLE) {
                return false;
            }
            const idx_t m_idx = measure_kinds.size();
            measure_kinds.push_back("min");
            measure_exprs.push_back(std::move(child));
            measure_types.push_back(child_type);
            planned.push_back({CombinerKind::Min, m_idx, bound_aggr.GetReturnType()});
        } else if (fname == "max") {
            const idx_t m_idx = measure_kinds.size();
            measure_kinds.push_back("max");
            measure_exprs.push_back(std::move(child));
            measure_types.push_back(child_type);
            planned.push_back({CombinerKind::Max, m_idx, bound_aggr.GetReturnType()});
        } else if (fname == "sum" || fname == "sum_no_overflow") {
            if (child_type.id() == LogicalTypeId::BIGINT) {
                const auto slot = measure_kinds.size();
                measure_kinds.push_back("wide_sum");
                measure_types.push_back(LogicalType::DECIMAL(38, 0));
                measure_exprs.push_back(std::move(child));
                planned.push_back({CombinerKind::WideSum, slot, bound_aggr.GetReturnType()});
                needs_projection = true;
                continue;
            }
            const LogicalType sum_ty = PartialSumFieldType(child_type);
            if (sum_ty.id() == LogicalTypeId::INVALID) {
                return false;
            }
            child_list_t<LogicalType> fields;
            fields.emplace_back("sum", sum_ty);
            fields.emplace_back("is_overflow", LogicalType::BOOLEAN);
            fields.emplace_back("is_empty", LogicalType::BOOLEAN);
            const idx_t m_idx = measure_kinds.size();
            measure_kinds.push_back("sum");
            measure_exprs.push_back(std::move(child));
            measure_types.push_back(LogicalType::STRUCT(std::move(fields)));
            planned.push_back({CombinerKind::SumV2, m_idx, bound_aggr.GetReturnType()});
            if (fname == "sum_no_overflow") {
                needs_projection = true;
            }
        } else if (fname == "avg" || fname == "mean") {
            if (scalar && child_type.id() == LogicalTypeId::BIGINT) {
                const auto slot = measure_kinds.size();
                measure_kinds.push_back("mean");
                measure_types.push_back(bound_aggr.GetReturnType());
                measure_exprs.push_back(std::move(child));
                planned.push_back({CombinerKind::Mean, slot, bound_aggr.GetReturnType()});
                continue;
            }
            if (child_type.id() == LogicalTypeId::BIGINT) {
                // Use overflow-free i128 wide sum + count for BIGINT AVG (e.g. ClickBench Q27).
                auto child_for_cnt = child->Copy();
                const idx_t m_idx = measure_kinds.size();
                measure_kinds.push_back("wide_sum");
                measure_exprs.push_back(std::move(child));
                measure_types.push_back(LogicalType::DECIMAL(38, 0));
                measure_kinds.push_back("count");
                measure_exprs.push_back(std::move(child_for_cnt));
                measure_types.push_back(LogicalType::UBIGINT);
                planned.push_back({CombinerKind::MeanWide, m_idx, bound_aggr.GetReturnType()});
                needs_projection = true;
                continue;
            }
            const LogicalType sum_ty = PartialSumFieldType(child_type);
            if (sum_ty.id() == LogicalTypeId::INVALID) {
                return false;
            }
            child_list_t<LogicalType> fields;
            fields.emplace_back("sum", sum_ty);
            fields.emplace_back("count", LogicalType::UBIGINT);
            const idx_t m_idx = measure_kinds.size();
            measure_kinds.push_back("mean");
            measure_exprs.push_back(std::move(child));
            measure_types.push_back(LogicalType::STRUCT(std::move(fields)));
            planned.push_back({CombinerKind::Mean, m_idx, bound_aggr.GetReturnType()});
            needs_projection = true;
        } else {
            return false;
        }
    }

    if (keys.empty() && (!is_ungrouped || measure_types.empty())) {
        return false;
    }

    // Only a maximum over the input snapshot can bound every partial
    // and every prefix of the host merge. Rewriting the scan loses it.
    const bool needs_bound = std::any_of(planned.begin(), planned.end(), [](const PlannedAgg &p) {
        return p.kind == CombinerKind::CountSum || p.kind == CombinerKind::DecimalSum ||
               p.kind == CombinerKind::Mean || p.kind == CombinerKind::MeanWide ||
               p.kind == CombinerKind::SumV2;
    });
    auto bound = needs_bound && !is_ungrouped && get->function.cardinality
                     ? get->function.cardinality(context, get->bind_data.get())
                     : nullptr;
    const bool bounded = bound && bound->has_max_cardinality;
    const bool narrow_count = bounded && bound->max_cardinality <= NumericLimits<int64_t>::Maximum();
    // Every prefix of a merge contains at most this many source rows.
    // Include the most negative signed value when bounding its magnitude.
    const auto narrow_sum = [&](const LogicalType &input) {
        if (!bounded || PartialSumFieldType(input) != LogicalType::BIGINT) {
            return false;
        }
        const auto bits = GetTypeIdSize(input.InternalType()) * 8;
        const auto magnitude = uint64_t(1) << (bits - 1);
        return bound->max_cardinality <= uint64_t(NumericLimits<int64_t>::Maximum()) / magnitude;
    };
    // A bounded integer reduction can pass the nullable sum itself.
    // Append counts for averages after the original measure slots.
    const bool plain = !is_ungrouped && !before_split && narrow_count &&
        std::all_of(planned.begin(), planned.end(), [&](const PlannedAgg &p) {
            if (p.kind == CombinerKind::CountSum) return true;
            if (p.kind != CombinerKind::SumV2 && p.kind != CombinerKind::Mean) return false;
            const auto &type = measure_exprs[p.slot]->GetReturnType();
            return narrow_sum(type) && (p.kind != CombinerKind::Mean || type.InternalType() != PhysicalType::INT32);
        }) && std::any_of(planned.begin(), planned.end(), [](const PlannedAgg &p) {
            return p.kind == CombinerKind::Mean;
        });
    if (plain) {
        needs_projection = false;
        for (const auto &p : planned) {
            if (p.kind == CombinerKind::CountSum) continue;
            measure_types[p.slot] = LogicalType::BIGINT;
            if (p.kind == CombinerKind::Mean) {
                measure_kinds[p.slot] = "merge_mean";
                measure_types.push_back(LogicalType::UBIGINT);
            }
        }
    }
    if (scalar) {
        for (const auto &p : planned) {
            if (p.kind == CombinerKind::MeanWide) {
                measure_types[p.slot + 1] = LogicalType::BIGINT;
            } else {
                measure_types[p.slot] = p.orig_return_type;
            }
        }
    }
    if (!grouped_aggregate_pushdown(*get, keys, measure_kinds, measure_exprs, input.start, input.end, input.predicates)) {
        return false;
    }

    // Rewrite GET to emit [k0..k(K-1), a0..a(M-1)].
    get->table_filters.ClearFilters();
    get->function.late_materialization = false;
    if (before_split) {
        // The optimizer may reorder or discard columns above the partials.
        get->function.projection_pushdown = false;
        get->function.projection_expression_pushdown = nullptr;
    }
    // Output slots no longer correspond to physical columns, so disable post-rewrite filter/stats hooks.
    get->function.filter_pushdown = false;
    get->function.pushdown_complex_filter = nullptr;
    get->function.statistics = nullptr;
    get->function.statistics_extended = nullptr;
    get->function.get_partition_stats = nullptr;
    const idx_t num_keys = keys.size();
    const idx_t num_measures = measure_types.size();
    const idx_t out_cols = num_keys + num_measures;
    auto &column_ids = get->GetMutableColumnIds();
    get->types.resize(out_cols);
    get->returned_types.resize(out_cols);
    column_ids.resize(out_cols);
    vector<Identifier> names(out_cols);
    for (idx_t i = 0; i < num_keys; i++) {
        names[i] = Identifier("k" + std::to_string(i));
        get->types[i] = keys[i]->GetReturnType();
        get->returned_types[i] = keys[i]->GetReturnType();
        column_ids[i] = ColumnIndex {i};
    }
    for (idx_t m = 0; m < num_measures; m++) {
        const idx_t col = num_keys + m;
        names[col] = Identifier("a" + std::to_string(m));
        get->types[col] = measure_types[m];
        get->returned_types[col] = measure_types[m];
        column_ids[col] = ColumnIndex {col};
    }
    get->names = std::move(names);
    get->projection_ids.clear();

    auto make_get_ref = [&](idx_t col) {
        return make_uniq<BoundColumnRefExpression>(
            get->types[col], ColumnBinding(get->table_index, ProjectionIndex(col)));
    };

    if (keys.empty()) {
        // Scalar states are merged by the adapter, preserving the single
        // result row even when the filter rejected every input.
        auto child = std::move(agg.children[0]);
        while (child.get() != get) {
            auto next = std::move(child->children[0]);
            child = std::move(next);
        }
        if (measure_types.size() == planned.size()) {
            get->table_index = agg.aggregate_index;
            op = std::move(child);
        } else {
            vector<unique_ptr<Expression>> results;
            for (const auto &p : planned) {
                if (p.kind == CombinerKind::MeanWide) {
                    results.push_back(FinishAverage(context, measure_exprs[p.slot]->GetReturnType(),
                                                    make_get_ref(p.slot), make_get_ref(p.slot + 1)));
                } else {
                    results.push_back(make_get_ref(p.slot));
                }
            }
            auto projection = make_uniq<LogicalProjection>(agg.aggregate_index, std::move(results));
            projection->children.push_back(std::move(child));
            op = std::move(projection);
        }
        return true;
    }

    // Update parent LogicalAggregate group refs to point to the rewritten GET.
    for (idx_t i = 0; i < agg.groups.size(); i++) {
        agg.groups[i] = make_uniq<BoundColumnRefExpression>(
            keys[i]->GetReturnType(), ColumnBinding(get->table_index, ProjectionIndex(i)));
    }

    vector<unique_ptr<Expression>> new_agg_exprs;
    vector<unique_ptr<Expression>> post_agg_exprs;
    const TableIndex old_group_index = agg.group_index;
    const TableIndex old_agg_index = agg.aggregate_index;
    const TableIndex new_group_index =
        needs_projection ? optimizer.binder.GenerateTableIndex() : old_group_index;
    const TableIndex new_agg_index =
        needs_projection ? optimizer.binder.GenerateTableIndex() : old_agg_index;

    idx_t count_slot = num_keys + measure_kinds.size();
    for (const auto &p : planned) {
        if (plain) {
            vector<unique_ptr<Expression>> args;
            args.push_back(make_get_ref(num_keys + p.slot));
            if (p.kind == CombinerKind::Mean) args.push_back(make_get_ref(count_slot++));
            auto name = p.kind == CombinerKind::Mean ? "scandal_merge_avg" :
                        p.kind == CombinerKind::CountSum ? "scandal_merge_count" : "sum_no_overflow";
            new_agg_exprs.push_back(BindBuiltinAgg(context, name, std::move(args)));
            continue;
        }
        switch (p.kind) {
        case CombinerKind::DistinctCount: {
            vector<unique_ptr<Expression>> args;
            args.push_back(make_get_ref(p.slot));
            auto new_expr =
                BindBuiltinAgg(context, "count", std::move(args), nullptr, AggregateType::DISTINCT);
            D_ASSERT(new_expr);
            const idx_t agg_col = new_agg_exprs.size();
            const LogicalType ret = new_expr->GetReturnType();
            new_agg_exprs.push_back(std::move(new_expr));
            if (needs_projection) {
                post_agg_exprs.push_back(make_uniq<BoundColumnRefExpression>(
                    ret, ColumnBinding(new_agg_index, ProjectionIndex(agg_col))));
            }
            break;
        }
        case CombinerKind::CountSum: {
            vector<unique_ptr<Expression>> args;
            unique_ptr<Expression> count = make_get_ref(num_keys + p.slot);
            if (narrow_count) {
                count = BoundCastExpression::AddCastToType(context, std::move(count), LogicalType::BIGINT);
            }
            args.push_back(std::move(count));
            auto new_expr = BindBuiltinAgg(context, narrow_count ? "sum_no_overflow" : "sum", std::move(args));
            D_ASSERT(new_expr);
            const idx_t agg_col = new_agg_exprs.size();
            const LogicalType ret = new_expr->GetReturnType();
            new_agg_exprs.push_back(std::move(new_expr));
            auto ref = make_uniq<BoundColumnRefExpression>(
                ret, ColumnBinding(new_agg_index, ProjectionIndex(agg_col)));
            auto count_value = BoundCastExpression::AddCastToType(context, std::move(ref), p.orig_return_type);
            if (is_ungrouped) {
                // No local keys on empty input: SUM has no rows, COUNT returns zero.
                auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, p.orig_return_type);
                result->GetChildrenMutable().push_back(std::move(count_value));
                result->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
                count_value = std::move(result);
            }
            post_agg_exprs.push_back(std::move(count_value));
            break;
        }
        case CombinerKind::Min: {
            vector<unique_ptr<Expression>> args;
            args.push_back(make_get_ref(num_keys + p.slot));
            auto new_expr = BindBuiltinAgg(context, "min", std::move(args));
            D_ASSERT(new_expr);
            const idx_t agg_col = new_agg_exprs.size();
            const LogicalType ret = new_expr->GetReturnType();
            new_agg_exprs.push_back(std::move(new_expr));
            if (needs_projection) {
                post_agg_exprs.push_back(make_uniq<BoundColumnRefExpression>(
                    ret, ColumnBinding(new_agg_index, ProjectionIndex(agg_col))));
            }
            break;
        }
        case CombinerKind::Max: {
            vector<unique_ptr<Expression>> args;
            args.push_back(make_get_ref(num_keys + p.slot));
            auto new_expr = BindBuiltinAgg(context, "max", std::move(args));
            D_ASSERT(new_expr);
            const idx_t agg_col = new_agg_exprs.size();
            const LogicalType ret = new_expr->GetReturnType();
            new_agg_exprs.push_back(std::move(new_expr));
            if (needs_projection) {
                post_agg_exprs.push_back(make_uniq<BoundColumnRefExpression>(
                    ret, ColumnBinding(new_agg_index, ProjectionIndex(agg_col))));
            }
            break;
        }
        case CombinerKind::DecimalSum: {
            vector<unique_ptr<Expression>> args;
            unique_ptr<Expression> partial = make_get_ref(num_keys + p.slot);
            const auto &input = measure_exprs[p.slot]->GetReturnType();
            // n * (10^precision - 1) bounds the absolute unscaled sum.
            // DECIMAL(18,s) is the largest signed 64-bit decimal input.
            const auto precision = DecimalType::GetWidth(input);
            constexpr idx_t max_decimal = 999999999999999999ULL;
            idx_t magnitude = 0;
            for (idx_t i = 0; i < precision && i < 18; ++i) {
                magnitude = magnitude * 10 + 9;
            }
            const bool narrow = bounded && precision <= 18 && bound->max_cardinality <= max_decimal / magnitude;
            if (narrow) {
                const auto type = LogicalType::DECIMAL(18, DecimalType::GetScale(input));
                partial = BoundCastExpression::AddCastToType(context, std::move(partial), type);
            }
            args.push_back(std::move(partial));
            auto expr = BindBuiltinAgg(context, "sum", std::move(args));
            D_ASSERT(expr);
            if (narrow && expr->Function().HasStatisticsCallback()) {
                // DuckDB binds the DECIMAL overload to sum even when
                // requested by name. Let its optimizer select the kernel.
                const auto scale = DecimalType::GetScale(input);
                const auto limit = static_cast<int64_t>(magnitude * bound->max_cardinality);
                vector<BaseStatistics> stats;
                stats.push_back(NumericStats::CreateUnknown(LogicalType::DECIMAL(18, scale)));
                NumericStats::SetMin(stats[0], Value::DECIMAL(-limit, 18, scale));
                NumericStats::SetMax(stats[0], Value::DECIMAL(limit, 18, scale));
                AggregateStatisticsInput info(expr->BindInfo().get(), stats, bound.get());
                expr->Function().GetStatisticsCallback()(context, *expr, info);
            }
            if (needs_projection) {
                post_agg_exprs.push_back(make_uniq<BoundColumnRefExpression>(
                    expr->GetReturnType(), ColumnBinding(new_agg_index, ProjectionIndex(new_agg_exprs.size()))));
            }
            new_agg_exprs.push_back(std::move(expr));
            break;
        }
        case CombinerKind::WideSum: {
            vector<unique_ptr<Expression>> args;
            args.push_back(BoundCastExpression::AddCastToType(context, make_get_ref(num_keys + p.slot), LogicalType::HUGEINT));
            auto sum = BindBuiltinAgg(context, "sum", std::move(args));
            auto ref = make_uniq<BoundColumnRefExpression>(
                sum->GetReturnType(), ColumnBinding(new_agg_index, ProjectionIndex(new_agg_exprs.size())));
            post_agg_exprs.push_back(BoundCastExpression::AddCastToType(context, std::move(ref), p.orig_return_type));
            new_agg_exprs.push_back(std::move(sum));
            break;
        }
        case CombinerKind::SumV2: {
            auto sum_field = BindStructExtract(context, make_get_ref(num_keys + p.slot), "sum");
            auto is_empty = BindStructExtract(context, make_get_ref(num_keys + p.slot), "is_empty");
            D_ASSERT(sum_field && is_empty);
            auto not_empty = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
            not_empty->GetChildrenMutable().push_back(std::move(is_empty));
            vector<unique_ptr<Expression>> args;
            args.push_back(std::move(sum_field));
            const auto narrow = narrow_sum(measure_exprs[p.slot]->GetReturnType());
            auto new_expr = BindBuiltinAgg(context, narrow ? "sum_no_overflow" : "sum",
                                           std::move(args), std::move(not_empty));
            D_ASSERT(new_expr);
            const idx_t agg_col = new_agg_exprs.size();
            const LogicalType ret = new_expr->GetReturnType();
            new_agg_exprs.push_back(std::move(new_expr));
            if (needs_projection) {
                auto ref = make_uniq<BoundColumnRefExpression>(
                    ret, ColumnBinding(new_agg_index, ProjectionIndex(agg_col)));
                post_agg_exprs.push_back(
                    BoundCastExpression::AddCastToType(context, std::move(ref), p.orig_return_type));
            }
            break;
        }
        case CombinerKind::Mean:
        case CombinerKind::MeanWide: {
            unique_ptr<Expression> sum_field;
            unique_ptr<Expression> cnt_field;
            unique_ptr<Expression> sum_filter;
            if (p.kind == CombinerKind::Mean) {
                sum_field = BindStructExtract(context, make_get_ref(num_keys + p.slot), "sum");
                cnt_field = BindStructExtract(context, make_get_ref(num_keys + p.slot), "count");
                // Guard SUM(sum) with FILTER (count > 0) so all-NULL groups yield NULL
                // instead of 0.0 / 0.0 = NaN under ieee_floating_point_ops = true.
                auto cnt_for_filter = BindStructExtract(context, make_get_ref(num_keys + p.slot), "count");
                D_ASSERT(cnt_for_filter);
                sum_filter = BoundComparisonExpression::Create(
                    ExpressionType::COMPARE_GREATERTHAN,
                    std::move(cnt_for_filter),
                    make_uniq<BoundConstantExpression>(Value::UBIGINT(0)));
            } else {
                sum_field = make_get_ref(num_keys + p.slot);
                cnt_field = make_get_ref(num_keys + p.slot + 1);
            }
            D_ASSERT(sum_field && cnt_field);
            vector<unique_ptr<Expression>> sum_args;
            sum_args.push_back(std::move(sum_field));
            const auto narrow = p.kind == CombinerKind::Mean && narrow_sum(measure_exprs[p.slot]->GetReturnType());
            auto sum_agg = BindBuiltinAgg(context, narrow ? "sum_no_overflow" : "sum",
                                          std::move(sum_args), std::move(sum_filter));
            vector<unique_ptr<Expression>> cnt_args;
            if (narrow_count) {
                cnt_field = BoundCastExpression::AddCastToType(context, std::move(cnt_field), LogicalType::BIGINT);
            }
            cnt_args.push_back(std::move(cnt_field));
            auto cnt_agg = BindBuiltinAgg(context, narrow_count ? "sum_no_overflow" : "sum", std::move(cnt_args));
            D_ASSERT(sum_agg && cnt_agg);
            const idx_t s_col = new_agg_exprs.size();
            const LogicalType s_ret = sum_agg->GetReturnType();
            new_agg_exprs.push_back(std::move(sum_agg));
            const idx_t c_col = new_agg_exprs.size();
            const LogicalType c_ret = cnt_agg->GetReturnType();
            new_agg_exprs.push_back(std::move(cnt_agg));

            post_agg_exprs.push_back(FinishAverage(
                context, measure_exprs[p.slot]->GetReturnType(),
                make_uniq<BoundColumnRefExpression>(s_ret, ColumnBinding(new_agg_index, ProjectionIndex(s_col))),
                make_uniq<BoundColumnRefExpression>(c_ret, ColumnBinding(new_agg_index, ProjectionIndex(c_col)))));
            break;
        }
        }
    }

    agg.expressions = std::move(new_agg_exprs);
    agg.group_stats.clear();
    agg.group_index = new_group_index;
    agg.aggregate_index = new_agg_index;
    agg.ResolveOperatorTypes();

    // Every intermediate projection has been substituted into the scan.
    while (agg.children[0].get() != get) {
        auto get_ptr = std::move(agg.children[0]->children[0]);
        agg.children[0] = std::move(get_ptr);
    }

    if (needs_projection) {
        const TableIndex new_proj_index = optimizer.binder.GenerateTableIndex();
        vector<unique_ptr<Expression>> all_proj_exprs;
        all_proj_exprs.reserve(agg.groups.size() + post_agg_exprs.size());
        for (idx_t i = 0; i < agg.groups.size(); i++) {
            all_proj_exprs.push_back(make_uniq<BoundColumnRefExpression>(
                agg.groups[i]->GetReturnType(), ColumnBinding(new_group_index, ProjectionIndex(i))));
        }
        for (auto &pe : post_agg_exprs) {
            all_proj_exprs.push_back(std::move(pe));
        }
        auto projection = make_uniq<LogicalProjection>(new_proj_index, std::move(all_proj_exprs));
        projection->children.push_back(std::move(op));
        op = std::move(projection);
        remaps.push_back({old_group_index, old_agg_index, new_proj_index, agg.groups.size()});
    }
    return true;
}

} // namespace duckdb
