// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "aggregate_fn_pushdown.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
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

        // A user aggregate in another schema can have the same unqualified name.
        const auto &definition = bound_aggr.Function().GetDefinition();
        if (!definition) {
            return op;
        }
        const auto &name = definition->GetQualifiedName();
        if ((!name.Catalog().empty() && name.Catalog() != SYSTEM_CATALOG) ||
            (!name.Schema().empty() && name.Schema() != DEFAULT_SCHEMA)) {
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

} // namespace

LogicalOperatorPtr TryPushdownAggregateFunctions(ClientContext &context, LogicalOperatorPtr plan) {
    // Visit the parent first. Replacing an inner aggregate with a GET must
    // never make an outer aggregate eligible in the same pass.
    if (plan->type == LOGICAL_AGGREGATE_AND_GROUP_BY) {
        plan = TryReplaceAggregate(context, std::move(plan));
    }
    for (auto &child : plan->children) {
        child = TryPushdownAggregateFunctions(context, std::move(child));
    }
    return plan;
}
