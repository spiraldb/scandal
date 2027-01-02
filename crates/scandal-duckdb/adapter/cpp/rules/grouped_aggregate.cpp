// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/grouped_aggregate.hpp"

#include <algorithm>

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "scan_state.hpp"

using enum LogicalOperatorType;

namespace duckdb {

LogicalGet *AggregateInput::Find(LogicalOperator &parent, optional_ptr<ExpressionRewriter> rewriter) {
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
    if (!is_table_scan(get.function) || !get.bind_data ||
        has_ordinality(get) ||
        get.extra_info.sample_options || get.row_group_order_options) {
        return nullptr;
    }
    // Only the early mixed DISTINCT rule consumes expressions before
    // DuckDB simplifies them. Rewrite this scan chain before copying filters.
    if (rewriter) { rewriter->VisitOperator(parent); }
    // A filter consumes its child's survivors. Preserve order within each level.
    std::reverse(filters.begin(), filters.end());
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

namespace {
template <class T>
struct MeanPartial {
    using STATE_TYPE = StructStateType<uint64_t, T>;
    static constexpr const char *STATE_NAMES[] = {"count", "sum"};
    uint64_t count;
    T sum;
};

template <bool Mean, class T = int64_t>
struct MergePartial {
    using State = typename std::conditional<Mean, MeanPartial<T>, uint64_t>::type;
    using Result = typename std::conditional<Mean, double, int64_t>::type;

    static void Add(State &s, uint64_t count, T sum) {
        if constexpr (Mean) {
            if (count > NumericLimits<uint64_t>::Maximum() - s.count)
                throw OutOfRangeException("AVG count overflow");
            s.count += count;
            if constexpr (std::is_same_v<T, hugeint_t>) s.sum = Hugeint::Add(s.sum, sum);
            else if constexpr (std::is_same_v<T, double>) s.sum += sum;
            else if (__builtin_add_overflow(s.sum, sum, &s.sum))
                throw OutOfRangeException("AVG sum overflow");
        } else {
            if (count > uint64_t(NumericLimits<int64_t>::Maximum()) - s)
                throw OutOfRangeException("COUNT overflow");
            s += count;
        }
    }

    template <class S, class OP>
    static void Combine(const S &src, S &dst, AggregateInputData &) {
        if constexpr (Mean) Add(dst, src.count, src.sum);
        else Add(dst, src, 0);
    }

    template <class R, class S>
    static void Finalize(S &s, R &result, AggregateFinalizeData &data) {
        if constexpr (!Mean) {
            result = int64_t(s);
        } else if (!s.count) {
            data.ReturnNull();
        } else if constexpr (std::is_same_v<T, hugeint_t>) {
            // Match DuckDB's decimal binder: DOUBLE scale, long double division.
            const auto &type = data.input.function.GetArguments()[0];
            const auto scale = type.id() == LogicalTypeId::DECIMAL ? DecimalType::GetScale(type) : 0;
            const double divisor = Hugeint::Cast<double>(Hugeint::POWERS_OF_TEN[scale]);
            result = double(Hugeint::Cast<long double>(s.sum) / (static_cast<long double>(s.count) * divisor));
        } else {
            result = double(s.sum) / double(s.count);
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
                    Add(s, n, UnifiedVectorFormat::GetData<T>(sums)[si]);
            } else Add(s, n, 0);
        });
    }

    // After binding, the optimizer can prove that the total count or
    // absolute sum fits for every prefix. Direct SQL calls stay checked.
    template <bool Bounded>
    static void Update(Vector inputs[], AggregateInputData &, idx_t, Vector &states, idx_t count) {
        auto &counts = inputs[Mean];
        if (counts.GetVectorType() == VectorType::CONSTANT_VECTOR &&
            states.GetVectorType() == VectorType::FLAT_VECTOR && !ConstantVector::IsNull(counts)) {
            const auto n = *ConstantVector::GetData<uint64_t>(counts);
            if (!n) return;
            auto ptr = FlatVector::GetData<State *>(states);
            if constexpr (!Mean) {
                for (idx_t i = 0; i < count; ++i) {
                    if constexpr (Bounded) *ptr[i] += n;
                    else Add(*ptr[i], n, 0);
                }
                return;
            } else if (inputs[0].GetVectorType() == VectorType::FLAT_VECTOR &&
                       !FlatVector::Validity(inputs[0]).CanHaveNull()) {
                auto sums = FlatVector::GetData<T>(inputs[0]);
                for (idx_t i = 0; i < count; ++i) {
                    if constexpr (Bounded) {
                        ptr[i]->count += n;
                        ptr[i]->sum += sums[i];
                    } else Add(*ptr[i], n, sums[i]);
                }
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

    static AggregateFunction Function(LogicalType type = LogicalType::BIGINT) {
        using A = AggregateFunction;
        vector<LogicalType> args;
        if constexpr (Mean) args.push_back(type);
        args.push_back(LogicalType::UBIGINT);
        A fn(Identifier(Mean ? "scandal_merge_avg" : "scandal_merge_count"), args,
             Mean ? LogicalType::DOUBLE : LogicalType::BIGINT,
             A::StateSize<State>, A::StateInitialize<State, MergePartial>, Update<false>,
             A::StateCombine<State, MergePartial>, A::StateFinalize<State, Result, MergePartial>,
             FunctionNullHandling::SPECIAL_HANDLING, Cluster);
        if (type.id() == LogicalTypeId::DECIMAL) {
            fn.SetBindCallback([](BindAggregateFunctionInput &input) -> unique_ptr<FunctionData> {
                auto &arg = input.GetArguments()[0];
                const auto &decimal = arg->GetReturnType();
                if (decimal.id() != LogicalTypeId::DECIMAL || DecimalType::GetWidth(decimal) != 38)
                    throw BinderException("Expected DECIMAL(38, scale) partial");
                input.GetBoundFunction().GetArguments()[0] = decimal;
                return nullptr;
            });
        }
        A::WireStructStateType<State>(fn);
        return fn;
    }
};
} // namespace

void RegisterMergeAggregates(DatabaseInstance &db) {
    ExtensionLoader loader(db, "scandal");
    loader.RegisterFunction(MergePartial<false>::Function());
    AggregateFunctionSet avg(MergePartial<true>::Function());
    avg.AddFunction(MergePartial<true, double>::Function(LogicalType::DOUBLE));
    avg.AddFunction(MergePartial<true, hugeint_t>::Function(LogicalType::HUGEINT));
    avg.AddFunction(MergePartial<true, hugeint_t>::Function(LogicalTypeId::DECIMAL));
    loader.RegisterFunction(std::move(avg));
}

namespace {

unique_ptr<BoundAggregateExpression> BindBuiltinAgg(ClientContext &context,
                                                    const string &name,
                                                    vector<unique_ptr<Expression>> args,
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
    return binder.BindAggregateFunction(entry, std::move(named_args), error, nullptr, aggr_type);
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

struct PlannedAgg {
    string merge;
    idx_t slot;
    bool distinct;
    bool bounded = false;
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

bool TryPushdownGroupedAggregate(Optimizer &optimizer,
                                 LogicalOperatorPtr &op,
                                 bool before_split, const Expression *having) {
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
    auto count_distinct = [&]() {
        return idx_t(std::count_if(agg.expressions.begin(), agg.expressions.end(), [](const auto &expr) {
            return expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
                   expr->template Cast<BoundAggregateExpression>().IsDistinct();
        }));
    };
    auto distinct = count_distinct();
    if (before_split && (!distinct || distinct == agg.expressions.size())) { return false; }
    AggregateInput input;
    auto &context = optimizer.context;
    const bool rewrite = before_split && !optimizer.OptimizerDisabled(OptimizerType::EXPRESSION_REWRITER);
    auto *get = input.Find(agg, rewrite ? &optimizer.rewriter : nullptr);
    if (!get) { return false; }
    // Rewriting drops DISTINCT where it has no effect, such as min(DISTINCT x).
    // Without a mixed DISTINCT left, the later rule handles the aggregate.
    distinct = count_distinct();
    if (before_split && !distinct) { return false; }
    const auto *proj = input.projection;
    vector<unique_ptr<Expression>> keys;
    keys.reserve(agg.groups.size() + 1);
    for (const auto &g : agg.groups) {
        auto cloned = g->Copy();
        if (!InlineProjectionRefs(cloned, proj, *get, true)) {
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
    const BoundAggregateExpression *distinct_input = nullptr;
    for (const auto &expr : agg.expressions) {
        if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) return false;
        const auto &a = expr->Cast<BoundAggregateExpression>();
        if (a.GetOrderBys() || a.StateExportMode() != AggregateStateExportMode::NONE ||
            !IsBuiltinAggregate(a)) return false;
        // The scan emits distinct tuples. DuckDB can deduplicate separate sets directly.
        if (a.IsDistinct()) {
            if (distinct_input && !Expression::Equals(distinct_input->GetFilter(), a.GetFilter())) return false;
            distinct_input = &a;
        }
        // Scalar decimal AVG needs the same final division as grouped AVG.
        const auto &name = a.Function().GetName();
        if (keys.empty() && (name == "avg" || name == "mean") && a.GetChildren().size() == 1 &&
            a.GetChildren()[0]->GetReturnType().id() == LogicalTypeId::DECIMAL) {
            keys.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
        }
    }
    const bool scalar = keys.empty() && !distinct;
    auto bound = !scalar && get->function.cardinality
                     ? get->function.cardinality(context, get->bind_data.get()) : nullptr;
    const bool count_fits = bound && bound->has_max_cardinality &&
                            bound->max_cardinality <= NumericLimits<int64_t>::Maximum();
    auto add = [&](const char *kind, unique_ptr<Expression> arg, LogicalType type) {
        measure_kinds.push_back(kind);
        measure_exprs.push_back(std::move(arg));
        measure_types.push_back(type);
    };
    for (const auto &expr : agg.expressions) {
        const auto &a = expr->Cast<BoundAggregateExpression>();
        const auto &name = a.Function().GetName();
        const idx_t slot = measure_types.size();
        const auto &result = a.GetReturnType();
        const bool star = name == "count_star" && !a.IsDistinct() && a.GetChildren().empty();
        if (star && !a.GetFilter()) {
            add("count_star", nullptr, scalar ? result : LogicalType::UBIGINT);
            planned.push_back({"scandal_merge_count", slot, false, count_fits});
            continue;
        }
        if (!star && a.GetChildren().size() != 1) return false;
        unique_ptr<Expression> child;
        if (star) child = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
        else child = a.GetChildren()[0]->Copy();
        if (!InlineProjectionRefs(child, proj, *get, true)) return false;
        const auto input_type = child->GetReturnType();
        if (a.GetFilter()) {
            // A rejected row contributes NULL, including to DISTINCT.
            auto predicate = a.GetFilter()->Copy();
            if (!InlineProjectionRefs(predicate, proj, *get, true)) return false;
            // DuckDB projects FILTER and the argument independently. CASE
            // short-circuits, so this rewrite may only combine total values.
            if (predicate->CanThrow() || child->CanThrow()) return false;
            child = make_uniq<BoundCaseExpression>(std::move(predicate), std::move(child),
                                                  make_uniq<BoundConstantExpression>(Value(input_type)));
        }
        if (a.IsDistinct()) {
            if (name != "count") return false;
            planned.push_back({"count", FindOrAddKey(keys, std::move(child)), true});
        } else if (star || name == "count") {
            add("count", std::move(child), scalar ? result : LogicalType::UBIGINT);
            planned.push_back({"scandal_merge_count", slot, false, count_fits});
        } else if (name == "min" || name == "max") {
            auto kind = name == "min" ? "min" : "max";
            add(kind, std::move(child), input_type);
            planned.push_back({kind, slot, false});
        } else {
            const bool mean = name == "avg" || name == "mean";
            if (!mean && name != "sum" && name != "sum_no_overflow") return false;
            auto type = PartialSumFieldType(input_type);
            const char *kind = "sum";
            bool sum_fits = false;
            if (input_type.id() == LogicalTypeId::DECIMAL) {
                kind = "decimal_sum";
                type = LogicalType::DECIMAL(38, DecimalType::GetScale(input_type));
                if (!mean && result != type) return false;
            } else if (input_type == LogicalType::BIGINT || (mean && input_type == LogicalType::INTEGER)) {
                kind = "wide_sum";
                type = LogicalType::HUGEINT;
            } else if (type == LogicalType::INVALID) {
                return false;
            } else if (type == LogicalType::BIGINT && bound && bound->has_max_cardinality) {
                // Include the most negative signed input in every prefix bound.
                const auto magnitude = uint64_t(1) << (GetTypeIdSize(input_type.InternalType()) * 8 - 1);
                sum_fits = bound->max_cardinality <= uint64_t(NumericLimits<int64_t>::Maximum()) / magnitude;
            }
            add(scalar && mean ? "mean" : kind, std::move(child), scalar ? result : type);
            if (mean && !scalar) add("count", measure_exprs[slot]->Copy(), LogicalType::UBIGINT);
            const auto merge = mean ? "scandal_merge_avg" : sum_fits ? "sum_no_overflow" : "sum";
            planned.push_back({merge, slot, false, sum_fits});
        }
    }
    // DuckDB retains both the merge and the filter. Verify the binding here,
    // before the adapter sees only expression slot numbers.
    const Expression *test = nullptr;
    if (having && keys.size() == 1 && agg.expressions.size() == 1 &&
        measure_kinds.size() == 1 && string(measure_kinds[0]) == "count_star" &&
        BoundComparisonExpression::IsComparison(*having)) {
        const auto &cmp = having->Cast<BoundFunctionExpression>();
        const auto &left = BoundComparisonExpression::Left(cmp);
        const auto &right = BoundComparisonExpression::Right(cmp);
        const auto &ref = left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT ? right : left;
        if (ref.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
            ref.Cast<BoundColumnRefExpression>().Binding() == ColumnBinding(agg.aggregate_index, ProjectionIndex(0))) {
            test = having;
        }
    }
    if (!grouped_aggregate_pushdown(*get, keys, measure_kinds, measure_exprs, input.start, input.end, input.predicates, test)) {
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
        get->table_index = agg.aggregate_index;
        op = std::move(child);
        return true;
    }

    // Update parent LogicalAggregate group refs to point to the rewritten GET.
    for (idx_t i = 0; i < agg.groups.size(); i++) {
        agg.groups[i] = make_uniq<BoundColumnRefExpression>(
            keys[i]->GetReturnType(), ColumnBinding(get->table_index, ProjectionIndex(i)));
    }

    vector<unique_ptr<Expression>> new_agg_exprs;
    for (const auto &p : planned) {
        vector<unique_ptr<Expression>> args;
        args.push_back(make_get_ref(p.distinct ? p.slot : num_keys + p.slot));
        if (p.merge == "scandal_merge_avg") args.push_back(make_get_ref(num_keys + p.slot + 1));
        auto merged = BindBuiltinAgg(context, p.merge, std::move(args),
                                     p.distinct ? AggregateType::DISTINCT : AggregateType::NON_DISTINCT);
        if (!merged || merged->GetReturnType() != agg.expressions[new_agg_exprs.size()]->GetReturnType())
            throw InternalException("Invalid grouped merge for %s", p.merge);
        if (p.bounded && p.merge == "scandal_merge_count")
            merged->FunctionMutable().SetStateUpdateCallback(MergePartial<false>::Update<true>);
        if (p.bounded && p.merge == "scandal_merge_avg")
            merged->FunctionMutable().SetStateUpdateCallback(MergePartial<true>::Update<true>);
        new_agg_exprs.push_back(std::move(merged));
    }
    agg.expressions = std::move(new_agg_exprs);
    agg.group_stats.clear();
    agg.ResolveOperatorTypes();

    // Every intermediate projection has been substituted into the scan.
    while (agg.children[0].get() != get) {
        auto get_ptr = std::move(agg.children[0]->children[0]);
        agg.children[0] = std::move(get_ptr);
    }

    return true;
}

} // namespace duckdb
