// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "aggregate_fn_pushdown.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "scan_state.hpp"
#include "table_function.h"
#include "table_function.hpp"

using enum LogicalOperatorType;

namespace {

LogicalGet *GetChildGet(const LogicalAggregate &agg) {
    if (agg.children.size() != 1) {
        return nullptr;
    }
    auto *op = agg.children[0].get();
    if (op->type == LOGICAL_PROJECTION && op->children.size() == 1) {
        // The entire projection disappears, including any unused expressions.
        for (const auto &expr : op->expressions) {
            // An unused constant is safe to discard, including DuckDB's
            // placeholder for a count with no input columns.
            if (expr->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
                continue;
            }
            if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
                expr->Cast<BoundColumnRefExpression>().Depth() != 0) {
                return nullptr;
            }
        }
        op = op->children[0].get();
    }
    if (op->type != LOGICAL_GET) {
        return nullptr;
    }
    LogicalGet &get = op->Cast<LogicalGet>();
    if (!is_scandal_scan(get.function) || !get.bind_data || get.dynamic_filters ||
        get.ordinality_idx.IsValid() ||
        get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY) {
        return nullptr;
    }
    return &get;
}

// DuckDB's type-pushdown discovery requires a cast callback. Aggregate pushdown
// needs only the input slot of this GET, possibly through one column alias.
optional<idx_t> ScanColumn(const BoundColumnRefExpression &column,
                           const LogicalOperator &child,
                           const LogicalGet &get) {
    if (column.Depth() != 0) {
        return nullopt;
    }
    auto binding = column.Binding();
    if (child.type == LOGICAL_PROJECTION) {
        const auto &projection = child.Cast<LogicalProjection>();
        const idx_t index = binding.column_index;
        if (binding.table_index != projection.table_index || index >= projection.expressions.size() ||
            projection.expressions[index]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
            return nullopt;
        }
        binding = projection.expressions[index]->Cast<BoundColumnRefExpression>().Binding();
    }
    const idx_t index = binding.column_index;
    const auto &columns = get.GetColumnIds();
    if (binding.table_index != get.table_index || index >= columns.size() ||
        !columns[index].HasPrimaryIndex() || columns[index].HasChildren() ||
        IsVirtualColumn(columns[index].GetPrimaryIndex())) {
        return nullopt;
    }
    return index;
}

bool IsUngrouped(const LogicalAggregate &agg) {
    return agg.groups.empty() && agg.grouping_sets.empty() && agg.grouping_functions.empty() &&
           !agg.expressions.empty();
}

bool IsBuiltinAggregate(const BoundAggregateExpression &bound_aggr) {
    // A user aggregate in another schema can have the same unqualified name.
    const auto &definition = bound_aggr.Function().GetDefinition();
    if (!definition) {
        return false;
    }
    const auto &name = definition->GetQualifiedName();
    return (name.Catalog().empty() || name.Catalog() == SYSTEM_CATALOG) &&
           (name.Schema().empty() || name.Schema() == DEFAULT_SCHEMA);
}

LogicalOperatorPtr TryReplaceAggregate(ClientContext &context, LogicalOperatorPtr op) {
    LogicalAggregate &agg = op->Cast<LogicalAggregate>();
    if (!IsUngrouped(agg)) {
        return op;
    }

    LogicalGet *const get = GetChildGet(agg);
    if (get == nullptr) {
        return op;
    }

    vector<std::pair<idx_t, const Expression &>> input;
    const idx_t aggregates_len = agg.expressions.size();
    input.reserve(aggregates_len);

    for (const auto &expr : agg.expressions) {
        if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
            return op;
        }
        const auto &bound_aggr = expr->Cast<BoundAggregateExpression>();
        if (bound_aggr.IsDistinct() || bound_aggr.GetFilter() != nullptr ||
            bound_aggr.GetOrderBys() != nullptr ||
            bound_aggr.StateExportMode() != AggregateStateExportMode::NONE) {
            return op;
        }
        if (!IsBuiltinAggregate(bound_aggr)) {
            return op;
        }
        if (bound_aggr.Function().GetName() == "count_star") {
            if (!bound_aggr.GetChildren().empty()) {
                return op;
            }
            input.emplace_back(COUNT_STAR_PROJ_IDX, *expr);
            continue;
        }

        if (bound_aggr.GetChildren().size() != 1 ||
            bound_aggr.GetChildren()[0]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
            return op;
        }
        const auto &bound_col = bound_aggr.GetChildren()[0]->Cast<BoundColumnRefExpression>();
        const auto index = ScanColumn(bound_col, *agg.children[0], *get);
        if (!index) {
            return op;
        }
        input.emplace_back(*index, *expr);
    }

    if (!aggregate_pushdown(context, {*get, input})) {
        return op;
    }
    // The scan now evaluates the table filters.
    get->table_filters.ClearFilters();

    // The result summarizes the relation and has no physical row identity.
    get->function.late_materialization = false;
    // Output slots no longer correspond to physical columns, so disable post-rewrite filter/stats hooks.
    get->function.filter_pushdown = false;
    get->function.pushdown_complex_filter = nullptr;
    get->function.statistics = nullptr;
    get->function.statistics_extended = nullptr;
    get->function.get_partition_stats = nullptr;
    // GET now returns one column per aggregate.
    const vector<ColumnIndex> scan_column_ids = get->GetColumnIds();
    auto &column_ids = get->GetMutableColumnIds();
    get->types.resize(aggregates_len);
    get->returned_types.resize(aggregates_len);
    column_ids.resize(aggregates_len);

    vector<Identifier> names(aggregates_len); // need a copy because we reference original names

    for (idx_t i = 0; i < aggregates_len; i++) {
        const auto &[column_index, expr] = input[i];
        if (column_index == COUNT_STAR_PROJ_IDX) {
            names[i] = "count_star()";
        } else {
            const idx_t storage_index = scan_column_ids[column_index].GetPrimaryIndex();
            names[i] = get->names[storage_index];
        }
        get->types[i] = expr.GetReturnType();
        get->returned_types[i] = expr.GetReturnType();
        column_ids[i] = ColumnIndex {i};
    }
    get->names = std::move(names);
    get->projection_ids.clear();
    get->table_index = agg.aggregate_index;

    unique_ptr<LogicalOperator> &child = agg.children[0];
    if (child->type == LOGICAL_GET) {
        return std::move(child);
    }
    D_ASSERT(child->type == LOGICAL_PROJECTION);
    D_ASSERT(child->children.size() == 1);
    D_ASSERT(child->children[0]->type == LOGICAL_GET);
    return std::move(child->children[0]);
}

// --- Grouped / DISTINCT / COUNT(DISTINCT) pushdown (scandal table scans only) ---

struct BindingRemap {
    TableIndex old_group_index;
    TableIndex old_agg_index;
    TableIndex new_proj_index;
    idx_t group_count;
};

struct ColumnRemap {
    ColumnBinding from;
    ColumnBinding to;
};

class AggBindingRemapper final : public LogicalOperatorVisitor {
public:
    AggBindingRemapper(vector<BindingRemap> remaps, vector<ColumnRemap> col_remaps)
        : remaps_(std::move(remaps)), col_remaps_(std::move(col_remaps)) {
    }

    void Apply(LogicalOperator &root) {
        VisitOperator(root);
    }

protected:
    unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override {
        const auto binding = expr.Binding();
        for (const auto &r : col_remaps_) {
            if (binding == r.from) {
                return make_uniq<BoundColumnRefExpression>(
                    expr.GetAlias(), expr.GetReturnType(), r.to, expr.Depth());
            }
        }
        for (const auto &r : remaps_) {
            if (binding.table_index == r.old_group_index) {
                return make_uniq<BoundColumnRefExpression>(
                    expr.GetAlias(),
                    expr.GetReturnType(),
                    ColumnBinding(r.new_proj_index, binding.column_index),
                    expr.Depth());
            }
            if (binding.table_index == r.old_agg_index) {
                return make_uniq<BoundColumnRefExpression>(
                    expr.GetAlias(),
                    expr.GetReturnType(),
                    ColumnBinding(r.new_proj_index, ProjectionIndex(r.group_count + binding.column_index)),
                    expr.Depth());
            }
        }
        return nullptr;
    }

private:
    vector<BindingRemap> remaps_;
    vector<ColumnRemap> col_remaps_;
};

LogicalGet *GetTableScanChildGet(const LogicalAggregate &agg, const LogicalProjection *&proj_out) {
    proj_out = nullptr;
    if (agg.children.size() != 1) {
        return nullptr;
    }
    auto *op = agg.children[0].get();
    if (op->type == LOGICAL_PROJECTION && op->children.size() == 1) {
        proj_out = &op->Cast<LogicalProjection>();
        op = op->children[0].get();
    }
    if (op->type != LOGICAL_GET) {
        return nullptr;
    }
    LogicalGet &get = op->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || get.dynamic_filters ||
        get.ordinality_idx.IsValid() ||
        get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY ||
        get.table_filters.HasMultiColumnFilters()) {
        return nullptr;
    }
    return &get;
}

bool InlineProjectionRefs(unique_ptr<Expression> &expr,
                          const LogicalProjection *proj,
                          const LogicalGet &get) {
    if (expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
        auto &col = expr->Cast<BoundColumnRefExpression>();
        if (col.Depth() != 0) {
            return false;
        }
        const auto binding = col.Binding();
        if (proj && binding.table_index == proj->table_index) {
            const idx_t idx = binding.column_index;
            if (idx >= proj->expressions.size()) {
                return false;
            }
            expr = proj->expressions[idx]->Copy();
            return InlineProjectionRefs(expr, nullptr, get);
        }
        const auto &columns = get.GetColumnIds();
        if (binding.table_index != get.table_index || binding.column_index >= columns.size() ||
            !columns[binding.column_index].HasPrimaryIndex() ||
            columns[binding.column_index].HasChildren() ||
            IsVirtualColumn(columns[binding.column_index].GetPrimaryIndex())) {
            return false;
        }
        // Rewrite alias to the physical column name so Rust's try_from_bound_expression
        // resolves it against bind_data.columns.
        const idx_t storage_idx = columns[binding.column_index].GetPrimaryIndex();
        col.SetAlias(get.names[storage_idx]);
        return true;
    }
    bool ok = true;
    ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
        if (ok && !InlineProjectionRefs(child, proj, get)) {
            ok = false;
        }
    });
    return ok;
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

bool TryPushdownGroupedAggregate(ClientContext &context,
                                 Optimizer &optimizer,
                                 LogicalOperatorPtr &op,
                                 vector<BindingRemap> &remaps) {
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
    // DuckDB lowers grouped COUNT(DISTINCT y) into an inner multi-key
    // LogicalAggregate(groups=[k1, ..., y], aggs=[]). Scandal has no
    // multi-key deduplication fast path and falls back to singleton groups.
    if (agg.expressions.empty() && agg.groups.size() > 1) {
        return false;
    }

    const LogicalProjection *proj = nullptr;
    LogicalGet *const get = GetTableScanChildGet(agg, proj);
    if (get == nullptr) {
        return false;
    }

    const bool is_ungrouped = agg.groups.empty();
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

        // Ungrouped non-distinct aggregates are handled by TryReplaceAggregate.
        if (is_ungrouped) {
            return false;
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

        if (fname == "count") {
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
        } else if (fname == "sum") {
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
        } else if (fname == "avg" || fname == "mean") {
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

    if (keys.empty()) {
        return false;
    }

    if (!grouped_aggregate_pushdown(*get, keys, measure_kinds, measure_exprs)) {
        return false;
    }

    // Rewrite GET to emit [k0..k(K-1), a0..a(M-1)].
    get->table_filters.ClearFilters();
    get->function.late_materialization = false;
    // Output slots no longer correspond to physical columns, so disable post-rewrite filter/stats hooks.
    get->function.filter_pushdown = false;
    get->function.pushdown_complex_filter = nullptr;
    get->function.statistics = nullptr;
    get->function.statistics_extended = nullptr;
    get->function.get_partition_stats = nullptr;
    const idx_t num_keys = keys.size();
    const idx_t num_measures = measure_kinds.size();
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

    // Update parent LogicalAggregate group refs to point to the rewritten GET.
    for (idx_t i = 0; i < agg.groups.size(); i++) {
        agg.groups[i] = make_uniq<BoundColumnRefExpression>(
            keys[i]->GetReturnType(), ColumnBinding(get->table_index, ProjectionIndex(i)));
    }

    auto make_get_ref = [&](idx_t col) {
        return make_uniq<BoundColumnRefExpression>(
            get->types[col], ColumnBinding(get->table_index, ProjectionIndex(col)));
    };

    vector<unique_ptr<Expression>> new_agg_exprs;
    vector<unique_ptr<Expression>> post_agg_exprs;
    const TableIndex old_group_index = agg.group_index;
    const TableIndex old_agg_index = agg.aggregate_index;
    const TableIndex new_group_index =
        needs_projection ? optimizer.binder.GenerateTableIndex() : old_group_index;
    const TableIndex new_agg_index =
        needs_projection ? optimizer.binder.GenerateTableIndex() : old_agg_index;

    for (const auto &p : planned) {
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
            args.push_back(make_get_ref(num_keys + p.slot));
            auto new_expr = BindBuiltinAgg(context, "sum", std::move(args));
            D_ASSERT(new_expr);
            const idx_t agg_col = new_agg_exprs.size();
            const LogicalType ret = new_expr->GetReturnType();
            new_agg_exprs.push_back(std::move(new_expr));
            auto ref = make_uniq<BoundColumnRefExpression>(
                ret, ColumnBinding(new_agg_index, ProjectionIndex(agg_col)));
            post_agg_exprs.push_back(BoundCastExpression::AddCastToType(context, std::move(ref), p.orig_return_type));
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
        case CombinerKind::SumV2: {
            auto sum_field = BindStructExtract(context, make_get_ref(num_keys + p.slot), "sum");
            auto is_empty = BindStructExtract(context, make_get_ref(num_keys + p.slot), "is_empty");
            D_ASSERT(sum_field && is_empty);
            auto not_empty = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
            not_empty->GetChildrenMutable().push_back(std::move(is_empty));
            vector<unique_ptr<Expression>> args;
            args.push_back(std::move(sum_field));
            auto new_expr = BindBuiltinAgg(context, "sum", std::move(args), std::move(not_empty));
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
            auto sum_agg = BindBuiltinAgg(context, "sum", std::move(sum_args), std::move(sum_filter));
            vector<unique_ptr<Expression>> cnt_args;
            cnt_args.push_back(std::move(cnt_field));
            auto cnt_agg = BindBuiltinAgg(context, "sum", std::move(cnt_args));
            D_ASSERT(sum_agg && cnt_agg);
            const idx_t s_col = new_agg_exprs.size();
            const LogicalType s_ret = sum_agg->GetReturnType();
            new_agg_exprs.push_back(std::move(sum_agg));
            const idx_t c_col = new_agg_exprs.size();
            const LogicalType c_ret = cnt_agg->GetReturnType();
            new_agg_exprs.push_back(std::move(cnt_agg));

            auto s_ref = BoundCastExpression::AddCastToType(
                context,
                make_uniq<BoundColumnRefExpression>(
                    s_ret, ColumnBinding(new_agg_index, ProjectionIndex(s_col))),
                LogicalType::DOUBLE);
            auto c_ref = BoundCastExpression::AddCastToType(
                context,
                make_uniq<BoundColumnRefExpression>(
                    c_ret, ColumnBinding(new_agg_index, ProjectionIndex(c_col))),
                LogicalType::DOUBLE);
            vector<unique_ptr<Expression>> div_args;
            div_args.push_back(std::move(s_ref));
            div_args.push_back(std::move(c_ref));
            FunctionBinder fn_binder(context);
            auto div_expr = fn_binder.BindScalarFunction(DEFAULT_SCHEMA, "/", std::move(div_args), true);
            D_ASSERT(div_expr);
            post_agg_exprs.push_back(
                BoundCastExpression::AddCastToType(context, std::move(div_expr), p.orig_return_type));
            break;
        }
        }
    }

    agg.expressions = std::move(new_agg_exprs);
    agg.group_stats.clear();
    agg.group_index = new_group_index;
    agg.aggregate_index = new_agg_index;
    agg.ResolveOperatorTypes();

    // Peel intermediate projection if present.
    if (proj != nullptr) {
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

bool TryPushdownDistinct(Optimizer &optimizer,
                         LogicalOperatorPtr &op,
                         vector<ColumnRemap> &col_remaps) {
    LogicalDistinct &distinct = op->Cast<LogicalDistinct>();
    if (distinct.distinct_type != DistinctType::DISTINCT || distinct.order_by != nullptr ||
        distinct.distinct_targets.empty() || distinct.children.size() != 1) {
        return false;
    }
    const LogicalProjection *proj = nullptr;
    auto *child_op = distinct.children[0].get();
    if (child_op->type == LOGICAL_PROJECTION && child_op->children.size() == 1) {
        proj = &child_op->Cast<LogicalProjection>();
        child_op = child_op->children[0].get();
    }
    if (child_op->type != LOGICAL_GET) {
        return false;
    }
    LogicalGet &get = child_op->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || get.dynamic_filters ||
        get.ordinality_idx.IsValid() ||
        get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY ||
        get.table_filters.HasMultiColumnFilters()) {
        return false;
    }

    const idx_t num_keys = distinct.distinct_targets.size();
    vector<unique_ptr<Expression>> keys;
    keys.reserve(num_keys);
    vector<ColumnBinding> old_get_bindings;

    if (proj != nullptr) {
        if (proj->expressions.size() != num_keys) {
            return false;
        }
        // Require distinct_targets to be a permutation of unique column refs to proj so
        // rewriting get/proj in proj's original slot order preserves every parent binding.
        vector<bool> seen(num_keys, false);
        for (const auto &t : distinct.distinct_targets) {
            if (t->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                return false;
            }
            const auto &col = t->Cast<BoundColumnRefExpression>();
            const auto binding = col.Binding();
            if (col.Depth() != 0 || binding.table_index != proj->table_index ||
                binding.column_index >= num_keys || seen[binding.column_index]) {
                return false;
            }
            seen[binding.column_index] = true;
        }
        for (const auto &pe : proj->expressions) {
            auto cloned = pe->Copy();
            if (!InlineProjectionRefs(cloned, nullptr, get)) {
                return false;
            }
            keys.push_back(std::move(cloned));
        }
    } else {
        if (!get.projection_ids.empty()) {
            return false;
        }
        const auto &columns = get.GetColumnIds();
        vector<bool> seen(columns.size(), false);
        old_get_bindings.reserve(num_keys);
        for (const auto &t : distinct.distinct_targets) {
            if (t->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                return false;
            }
            const auto &col = t->Cast<BoundColumnRefExpression>();
            const auto binding = col.Binding();
            if (col.Depth() != 0 || binding.table_index != get.table_index ||
                binding.column_index >= columns.size() || seen[binding.column_index]) {
                return false;
            }
            seen[binding.column_index] = true;
            old_get_bindings.push_back(binding);
            auto cloned = t->Copy();
            if (!InlineProjectionRefs(cloned, nullptr, get)) {
                return false;
            }
            keys.push_back(std::move(cloned));
        }
    }

    vector<const char *> no_kinds;
    vector<unique_ptr<Expression>> no_exprs;
    if (!grouped_aggregate_pushdown(get, keys, no_kinds, no_exprs)) {
        return false;
    }

    get.table_filters.ClearFilters();
    get.function.late_materialization = false;
    get.function.filter_pushdown = false;
    get.function.pushdown_complex_filter = nullptr;
    get.function.statistics = nullptr;
    get.function.statistics_extended = nullptr;
    get.function.get_partition_stats = nullptr;
    auto &column_ids = get.GetMutableColumnIds();
    get.types.resize(num_keys);
    get.returned_types.resize(num_keys);
    column_ids.resize(num_keys);
    vector<Identifier> names(num_keys);
    for (idx_t i = 0; i < num_keys; i++) {
        names[i] = Identifier("k" + std::to_string(i));
        get.types[i] = keys[i]->GetReturnType();
        get.returned_types[i] = keys[i]->GetReturnType();
        column_ids[i] = ColumnIndex {i};
    }
    get.names = std::move(names);
    get.projection_ids.clear();

    if (proj != nullptr) {
        auto &mut_proj = distinct.children[0]->Cast<LogicalProjection>();
        for (idx_t i = 0; i < num_keys; i++) {
            mut_proj.expressions[i] = make_uniq<BoundColumnRefExpression>(
                get.types[i], ColumnBinding(get.table_index, ProjectionIndex(i)));
        }
        // distinct.distinct_targets already reference (mut_proj.table_index, orig_slot)
        // with matching types, so parent bindings remain intact without remapping.
    } else {
        const TableIndex new_table_index = optimizer.binder.GenerateTableIndex();
        get.table_index = new_table_index;
        for (idx_t i = 0; i < num_keys; i++) {
            const ColumnBinding new_binding(new_table_index, ProjectionIndex(i));
            distinct.distinct_targets[i] =
                make_uniq<BoundColumnRefExpression>(get.types[i], new_binding);
            col_remaps.push_back({old_get_bindings[i], new_binding});
        }
    }
    distinct.ResolveOperatorTypes();
    return true;
}

LogicalOperatorPtr WalkPushdown(ClientContext &context,
                                Optimizer &optimizer,
                                LogicalOperatorPtr plan,
                                vector<BindingRemap> &remaps,
                                vector<ColumnRemap> &col_remaps) {
    // Visit the parent first. Replacing an inner aggregate with a GET must
    // never make an outer aggregate eligible in the same pass.
    if (plan->type == LOGICAL_AGGREGATE_AND_GROUP_BY) {
        if (!TryPushdownGroupedAggregate(context, optimizer, plan, remaps)) {
            plan = TryReplaceAggregate(context, std::move(plan));
        }
    } else if (plan->type == LOGICAL_DISTINCT) {
        TryPushdownDistinct(optimizer, plan, col_remaps);
    }
    for (auto &child : plan->children) {
        child = WalkPushdown(context, optimizer, std::move(child), remaps, col_remaps);
    }
    return plan;
}

} // namespace

LogicalOperatorPtr TryPushdownAggregateFunctions(ClientContext &context,
                                                 Optimizer &optimizer,
                                                 LogicalOperatorPtr plan) {
    vector<BindingRemap> remaps;
    vector<ColumnRemap> col_remaps;
    plan = WalkPushdown(context, optimizer, std::move(plan), remaps, col_remaps);
    if (!remaps.empty() || !col_remaps.empty()) {
        AggBindingRemapper remapper(std::move(remaps), std::move(col_remaps));
        remapper.Apply(*plan);
    }
    return plan;
}
