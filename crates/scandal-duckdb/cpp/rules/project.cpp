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

// List reductions can feed a cast or arithmetic expression whose overflow,
// rounding or division rules belong to DuckDB. Keep that parent in place
// and replace its inputs atomically once the reader accepts all of them.
using OutputSlots = vector<unique_ptr<Expression> *>;

static void CollectInputs(unique_ptr<Expression> &expr, OutputSlots &slots, bool &reduced) {
    if (expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
        auto &name = expr->Cast<BoundFunctionExpression>().Function().GetName();
        if (name == "list_aggr" || name == "list_aggregate") {
            reduced = true;
            slots.push_back(&expr);
            return;
        }
    }
    if (expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
        slots.push_back(&expr);
        return;
    }
    ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) {
        CollectInputs(child, slots, reduced);
    });
}

static bool PushOutputs(LogicalGet &get, const OutputSlots &slots) {
    vector<unique_ptr<Expression>> outputs;
    vector<const void *> expressions;
    for (auto slot : slots) {
        auto copy = (*slot)->Copy();
        if (!InlineProjectionRefs(copy, nullptr, get, true) || !BuiltinsOnly(*copy)) return false;
        expressions.push_back(copy.get());
        outputs.push_back(std::move(copy));
    }
    if (!duckdb_vx_project(table_scan_ffi_bind(get.bind_data.get()), expressions.data(),
                           outputs.size(), get.returned_types.size())) return false;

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
        auto &slot = *slots[i];
        slot = make_uniq<BoundColumnRefExpression>(slot->GetAlias(), get.types[i], bindings[i]);
    }
    return true;
}

void plan_projections(LogicalOperator &plan) {
    for (auto &child : plan.children) plan_projections(*child);
    if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION || plan.children.size() != 1 ||
        plan.children[0]->type != LogicalOperatorType::LOGICAL_GET) return;
    auto &get = plan.children[0]->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || has_ordinality(get)) return;
    OutputSlots slots;
    bool computed = false;
    for (auto &expr : plan.expressions) {
        computed |= expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF;
        slots.push_back(&expr);
    }
    if (!computed || PushOutputs(get, slots)) return;

    slots.clear();
    bool reduced = false;
    for (auto &expr : plan.expressions) CollectInputs(expr, slots, reduced);
    if (reduced) PushOutputs(get, slots);
}
} // namespace duckdb
