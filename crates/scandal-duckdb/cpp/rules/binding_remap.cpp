// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/binding_remap.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

AggBindingRemapper::AggBindingRemapper(vector<ColumnRemap> col_remaps)
    : col_remaps_(std::move(col_remaps)) {
}

void AggBindingRemapper::Apply(LogicalOperator &root) {
    VisitOperator(root);
}

unique_ptr<Expression> AggBindingRemapper::VisitReplace(BoundColumnRefExpression &expr,
                                                        unique_ptr<Expression> *) {
    const auto binding = expr.Binding();
    for (const auto &r : col_remaps_) {
        if (binding == r.from) {
            return make_uniq<BoundColumnRefExpression>(
                expr.GetAlias(), expr.GetReturnType(), r.to, expr.Depth());
        }
    }
    return nullptr;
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

bool InlineProjectionRefs(unique_ptr<Expression> &expr,
                          const LogicalProjection *proj,
                          const LogicalGet &get, bool allow_struct) {
    if (expr->IsVolatile()) { return false; }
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
            const auto &source = *proj->expressions[idx];
            if (source.IsVolatile()) {
                return false;
            }
            expr = source.Copy();
            const auto *input = proj->children[0].get();
            while ((input->type == LogicalOperatorType::LOGICAL_LIMIT ||
                    input->type == LogicalOperatorType::LOGICAL_FILTER) && input->children.size() == 1) {
                input = input->children[0].get();
            }
            const auto *next = input->type == LogicalOperatorType::LOGICAL_PROJECTION
                                   ? &input->Cast<LogicalProjection>() : nullptr;
            return InlineProjectionRefs(expr, next, get, allow_struct);
        }
        const auto &columns = get.GetColumnIds();
        if (binding.table_index != get.table_index || binding.column_index >= columns.size() ||
            !columns[binding.column_index].HasPrimaryIndex() ||
            IsVirtualColumn(columns[binding.column_index].GetPrimaryIndex())) {
            return false;
        }
        // Rewrite alias to the physical column name so Rust's try_from_bound_expression
        // resolves it against bind_data.columns.
        const idx_t storage_idx = columns[binding.column_index].GetPrimaryIndex();
        // Child indexes can describe a projection mask on the original struct.
        // Only rebind that case, never an extracted or retyped reference.
        if (columns[binding.column_index].HasChildren() &&
            (!allow_struct || col.GetReturnType().id() != LogicalTypeId::STRUCT ||
             col.GetReturnType() != get.returned_types[storage_idx])) {
            return false;
        }
        col.SetAlias(get.names[storage_idx]);
        return true;
    }
    bool ok = true;
    ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
        if (ok && !InlineProjectionRefs(child, proj, get, allow_struct)) {
            ok = false;
        }
    });
    return ok;
}

} // namespace duckdb
