// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/binding_remap.hpp"
#include "scan_state.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

extern "C" bool duckdb_vx_project(void *bind, const void *const *expressions, size_t count, size_t first);

namespace duckdb {

bool BuiltinsOnly(const Expression &expr) {
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
        const auto &definition = expr.Cast<BoundFunctionExpression>().Function().GetDefinition();
        if (!definition) return false;
        const auto &name = definition->GetQualifiedName();
        if ((!name.Catalog().empty() && name.Catalog() != SYSTEM_CATALOG) ||
            (!name.Schema().empty() && name.Schema() != DEFAULT_SCHEMA)) return false;
    }
    bool valid = true;
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
        valid = valid && BuiltinsOnly(child);
    });
    return valid;
}

void plan_projections(LogicalOperator &plan) {
    for (auto &child : plan.children) plan_projections(*child);
    if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION || plan.children.size() != 1) return;
    // Views can leave a chain of column-only projections over the scan.
    auto *scan = &plan.children[0];
    const LogicalProjection *projection = nullptr;
    while ((*scan)->type == LogicalOperatorType::LOGICAL_PROJECTION) {
        auto &child = (*scan)->Cast<LogicalProjection>();
        for (const auto &expr : child.expressions) {
            if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) return;
        }
        if (!projection) projection = &child;
        scan = &child.children[0];
    }
    if ((*scan)->type != LogicalOperatorType::LOGICAL_GET) return;
    auto &get = (*scan)->Cast<LogicalGet>();
    if (get.has_pushed_projection || !is_table_scan(get.function) || !get.bind_data || has_ordinality(get)) return;
    vector<unique_ptr<Expression>> outputs;
    vector<const void *> expressions;
    bool computed = false;
    for (auto &expr : plan.expressions) {
        computed |= expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF;
        auto copy = expr->Copy();
        if (!InlineProjectionRefs(copy, projection, get, true) || !BuiltinsOnly(*copy)) return;
        expressions.push_back(copy.get());
        outputs.push_back(std::move(copy));
    }
    if (!computed || !duckdb_vx_project(table_scan_ffi_bind(get.bind_data.get()), expressions.data(),
                                         outputs.size(), get.returned_types.size())) return;

    if (projection) {
        auto source = std::move(*scan);
        plan.children[0] = std::move(source);
    }
    // Keep filter indices in the original GET. Only the new expression slots
    // leave the scan. The parent projection preserves bindings and aliases.
    get.has_pushed_projection = true;
    get.projection_ids.clear();
    get.types.clear();
    for (auto &expr : outputs) {
        auto field = get.returned_types.size();
        get.returned_types.push_back(expr->GetReturnType());
        get.names.emplace_back("expr_" + to_string(field));
        get.types.push_back(expr->GetReturnType());
        get.projection_ids.push_back(get.AddColumnId(field));
    }
    const auto bindings = get.GetColumnBindings();
    for (idx_t i = 0; i < outputs.size(); i++) {
        plan.expressions[i] = make_uniq<BoundColumnRefExpression>(
            plan.expressions[i]->GetAlias(), get.types[i], bindings[i]);
    }
}
} // namespace duckdb
