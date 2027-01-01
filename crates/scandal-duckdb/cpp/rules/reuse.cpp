// SPDX-License-Identifier: Apache-2.0
#include "rules/binding_remap.hpp"
#include "table_function.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"

namespace duckdb {
namespace {

// Comparisons evaluate both arguments. A disjunction can start with
// any term, so each one must already evaluate the projected expression.
bool RequiredBy(const Expression &predicate, const Expression &value) {
    if (predicate.Equals(value)) return true;
    if (BoundComparisonExpression::IsComparison(predicate)) {
        auto &comparison = predicate.Cast<BoundFunctionExpression>();
        return BoundComparisonExpression::Left(comparison).Equals(value) ||
               BoundComparisonExpression::Right(comparison).Equals(value);
    }
    if (predicate.GetExpressionType() != ExpressionType::CONJUNCTION_OR) return false;
    bool all = true;
    ExpressionIterator::EnumerateChildren(predicate, [&](const Expression &child) {
        all = all && RequiredBy(child, value);
    });
    return all;
}

bool UseOutputs(unique_ptr<Expression> &expr, const LogicalProjection &project) {
    for (idx_t i = 0; i < project.expressions.size(); ++i) {
        if (expr->Equals(*project.expressions[i])) {
            expr = make_uniq<BoundColumnRefExpression>(
                expr->GetAlias(), expr->GetReturnType(), ColumnBinding(project.table_index, ProjectionIndex(i)));
            return true;
        }
    }
    if (expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) return false;
    bool ok = true;
    ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
        ok = ok && UseOutputs(child, project);
    });
    return ok;
}

} // namespace

// DuckDB may have inlined the select list into a residual filter. Put
// its producer back below that filter so projection pushdown sees it.
void reuse_filter_outputs(LogicalOperatorPtr &plan) {
    for (auto &child : plan->children) reuse_filter_outputs(child);
    if (plan->type != LogicalOperatorType::LOGICAL_PROJECTION || plan->children.size() != 1 ||
        plan->children[0]->type != LogicalOperatorType::LOGICAL_FILTER) return;
    auto &project = plan->Cast<LogicalProjection>();
    auto &filter = project.children[0]->Cast<LogicalFilter>();
    if (filter.children.size() != 1 || filter.children[0]->type != LogicalOperatorType::LOGICAL_GET ||
        !is_table_scan(filter.children[0]->Cast<LogicalGet>().function) ||
        filter.expressions.size() != 1 || filter.expressions[0]->IsVolatile()) return;
    auto predicate = filter.expressions[0]->Copy();
    bool shared = false;
    for (auto &value : project.expressions) {
        if (value->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) continue;
        if (value->IsVolatile() || value->HasParameter() || !BuiltinsOnly(*value) ||
            !RequiredBy(*predicate, *value)) return;
        shared = true;
    }
    if (!shared || !UseOutputs(predicate, project)) return;
    filter.expressions[0] = std::move(predicate);
    filter.projection_map.clear();
    auto top = std::move(project.children[0]);
    project.children[0] = std::move(filter.children[0]);
    filter.children[0] = std::move(plan);
    plan = std::move(top);
    plan->ResolveOperatorTypes();
}
} // namespace duckdb
