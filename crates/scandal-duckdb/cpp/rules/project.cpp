// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/binding_remap.hpp"
#include "scan_state.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"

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

// DuckDB inserts a projection to compress grouping keys. A list forwarded
// solely to one reduction can carry the result through the same slot. Keep
// key compression, filters and the outer aggregate where DuckDB put them.
static bool ProjectAggregateInputs(LogicalAggregate &aggregate, LogicalOperator &input) {
    OutputSlots slots;
    bool reduced = false;
    for (auto &expr : aggregate.groups) CollectInputs(expr, slots, reduced);
    for (auto &expr : aggregate.expressions) CollectInputs(expr, slots, reduced);
    if (!reduced) return false;
    if (input.type == LogicalOperatorType::LOGICAL_GET) {
        auto &get = input.Cast<LogicalGet>();
        return is_table_scan(get.function) && get.bind_data && !has_ordinality(get) && PushOutputs(get, slots);
    }
    if (input.type != LogicalOperatorType::LOGICAL_PROJECTION || input.children.size() != 1 ||
        input.children[0]->type != LogicalOperatorType::LOGICAL_GET) return false;
    auto &project = input.Cast<LogicalProjection>();
    auto &get = input.children[0]->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || has_ordinality(get)) return false;

    // Count every reference, including ordered and filtered aggregate inputs.
    vector<idx_t> uses(project.expressions.size(), 0);
    vector<unique_ptr<Expression> *> reductions(uses.size(), nullptr);
    for (auto slot : slots) {
        vector<ColumnBinding> refs;
        ExpressionIterator::VisitExpressionClass(**slot, ExpressionClass::BOUND_COLUMN_REF,
            [&](const Expression &e) { refs.push_back(e.Cast<BoundColumnRefExpression>().Binding()); });
        for (auto ref : refs) {
            if (ref.table_index != project.table_index || ref.column_index >= uses.size()) return false;
            ++uses[ref.column_index];
            if (refs.size() == 1 && (*slot)->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                reductions[ref.column_index] = slot;
            }
        }
    }
    vector<unique_ptr<Expression>> copies(uses.size());
    slots.clear();
    reduced = false;
    for (idx_t i = 0; i < uses.size(); ++i) {
        auto &source = project.expressions[i];
        if (uses[i] == 1 && reductions[i] && source->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
            copies[i] = (*reductions[i])->Copy();
            ExpressionIterator::VisitExpressionClassMutable(copies[i], ExpressionClass::BOUND_COLUMN_REF,
                [&](unique_ptr<Expression> &ref) { ref = source->Copy(); });
            slots.push_back(&copies[i]);
            reduced = true;
        } else {
            CollectInputs(source, slots, reduced);
        }
    }
    if (!reduced || !PushOutputs(get, slots)) return false;
    for (idx_t i = 0; i < copies.size(); ++i) {
        if (!copies[i]) continue;
        auto &target = *reductions[i];
        target = make_uniq<BoundColumnRefExpression>(target->GetAlias(), copies[i]->GetReturnType(),
                                                     ColumnBinding(project.table_index, ProjectionIndex(i)));
        project.expressions[i] = std::move(copies[i]);
    }
    project.ResolveOperatorTypes();
    return true;
}

// A view can leave a projection that only renames or reorders columns.
// Keep the consumer's aliases and types, replacing only the input bindings.
static void InlineForwarders(LogicalOperator &plan) {
    for (auto &child : plan.children) InlineForwarders(*child);
    if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION || plan.children.size() != 1 ||
        plan.children[0]->type != LogicalOperatorType::LOGICAL_PROJECTION) return;
    auto &inner = plan.children[0]->Cast<LogicalProjection>();
    if (inner.children.size() != 1 || inner.children[0]->type != LogicalOperatorType::LOGICAL_GET) return;
    auto &get = inner.children[0]->Cast<LogicalGet>();
    if (!is_table_scan(get.function) || !get.bind_data || has_ordinality(get)) return;
    for (auto &expr : inner.expressions) {
        if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
            expr->Cast<BoundColumnRefExpression>().Depth()) return;
    }
    for (auto &expr : plan.expressions) {
        ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
            expr, [&](BoundColumnRefExpression &ref, auto &) {
                auto &binding = ref.BindingMutable();
                if (!ref.Depth() && binding.table_index == inner.table_index) {
                    binding = inner.expressions[binding.column_index]->Cast<BoundColumnRefExpression>().Binding();
                }
            });
    }
    auto input = std::move(inner.children[0]);
    plan.children[0] = std::move(input);
}

static void PushProjections(LogicalOperator &plan) {
    if (plan.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && plan.children.size() == 1 &&
        ProjectAggregateInputs(plan.Cast<LogicalAggregate>(), *plan.children[0])) return;
    for (auto &child : plan.children) PushProjections(*child);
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
void plan_projections(LogicalOperator &plan) {
    InlineForwarders(plan);
    PushProjections(plan);
}

} // namespace duckdb
