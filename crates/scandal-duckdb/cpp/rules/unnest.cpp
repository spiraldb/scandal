// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "rules/unnest.hpp"
#include "rules/binding_remap.hpp"
#include "multi_file_reader.hpp"
#include "table_function.hpp"

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "scan_state.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"

extern "C" bool duckdb_vx_scan_rows(const void *bind);

#include <algorithm>

using enum LogicalOperatorType;

namespace {

struct RewrittenUnnest {
    TableIndex unnest_index;
    idx_t unnest_slot;
    TableIndex get_table_index;
    ProjectionIndex get_col_idx;
    idx_t storage_idx;
    LogicalType elem_type;
    LogicalGet *get_ptr;
};

class BindingUseCounter final : public LogicalOperatorVisitor {
public:
    idx_t CountFor(ColumnBinding target) const {
        for (const auto &[binding, count] : counts_) {
            if (binding == target) {
                return count;
            }
        }
        return 0;
    }

protected:
    unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override {
        for (auto &[binding, count] : counts_) {
            if (binding == expr.Binding()) {
                ++count;
                return nullptr;
            }
        }
        counts_.emplace_back(expr.Binding(), 1);
        return nullptr;
    }

private:
    vector<std::pair<ColumnBinding, idx_t>> counts_;
};

ColumnBinding MapRewrittenBinding(ColumnBinding binding, const vector<RewrittenUnnest> &rewritten) {
    for (const auto &r : rewritten) {
        if (binding.table_index == r.unnest_index && binding.column_index == r.unnest_slot) {
            return ColumnBinding(r.get_table_index, r.get_col_idx);
        }
    }
    return binding;
}

class ColumnBindingRemapper final : public LogicalOperatorVisitor {
public:
    explicit ColumnBindingRemapper(const vector<RewrittenUnnest> &rewritten) : rewritten_(rewritten) {
    }

    void ApplyToOperatorExpressions(LogicalOperator &op) {
        VisitOperatorExpressions(op);
    }

protected:
    unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override {
        const auto binding = expr.Binding();
        for (const auto &r : rewritten_) {
            if (binding.table_index == r.unnest_index && binding.column_index == r.unnest_slot) {
                return make_uniq<BoundColumnRefExpression>(expr.GetAlias(),
                                                           r.elem_type,
                                                           ColumnBinding(r.get_table_index, r.get_col_idx),
                                                           expr.Depth());
            }
        }
        return nullptr;
    }

private:
    const vector<RewrittenUnnest> &rewritten_;
};

void RemapOperatorProjectionMap(LogicalOperator &op,
                                idx_t child_idx,
                                const vector<ColumnBinding> &old_cb,
                                const vector<ColumnBinding> &new_cb,
                                const vector<RewrittenUnnest> &rewritten) {
    auto proj_map = LogicalOperatorVisitor::GetProjectionMap(op, child_idx);
    if (!proj_map || proj_map->empty()) {
        return;
    }
    for (auto &proj_idx : *proj_map) {
        if (proj_idx >= old_cb.size()) {
            continue;
        }
        const ColumnBinding target = MapRewrittenBinding(old_cb[proj_idx], rewritten);
        for (idx_t i = 0; i < new_cb.size(); ++i) {
            if (new_cb[i] == target) {
                proj_idx = ProjectionIndex(i);
                break;
            }
        }
    }
}

bool IsPassThrough(const LogicalOperator &op) {
    if (op.type != LOGICAL_PROJECTION || op.children.size() != 1) {
        return false;
    }
    const auto &expressions = op.Cast<LogicalProjection>().expressions;
    return std::all_of(expressions.begin(), expressions.end(), [](const auto &expr) {
        return expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
    });
}

bool IsSafeFilterConjunct(const Expression &expr) {
    return !expr.HasSubquery() && !expr.IsAggregate() && !expr.IsWindow() && !expr.HasParameter() &&
           !expr.IsVolatile() && !expr.CanThrow();
}

// A native scan can run a guard that our reader leaves to DuckDB. In one
// filter DuckDB may try a derived predicate on a throwing cast first, or
// reorder conjuncts at runtime. Keep the guard on the input of that filter.
void SeparateGuards(LogicalFilter &filter) {
    auto &terms = filter.expressions;
    if (terms.size() < 2 ||
        std::any_of(terms.begin(), terms.end(), [](const auto &e) { return e->IsVolatile(); })) {
        return;
    }
    const auto first_guard = std::stable_partition(terms.begin(), terms.end(),
                                                   [](const auto &e) { return e->CanThrow(); });
    if (first_guard == terms.begin() || first_guard == terms.end()) {
        return;
    }
    auto guard = make_uniq<LogicalFilter>();
    for (auto it = first_guard; it != terms.end(); ++it) {
        guard->expressions.push_back(std::move(*it));
    }
    terms.erase(first_guard, terms.end());
    guard->children.push_back(std::move(filter.children[0]));
    filter.children[0] = std::move(guard);
}

bool CanClearListColumnTableFilter(const LogicalGet &get, ProjectionIndex col_ids_idx) {
    const auto tf = get.table_filters.TryGetFilterByColumnIndex(col_ids_idx);
    if (!tf) {
        return true;
    }
    if (tf->filter_type != TableFilterType::EXPRESSION_FILTER) {
        return false;
    }
    const auto &ef = tf->Cast<ExpressionFilter>();
    if (!ef.column_indexes.empty() || !ef.expr ||
        ef.expr->GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
        return false;
    }
    const auto &children = ef.expr->Cast<BoundOperatorExpression>().GetChildren();
    return children.size() == 1 && ExpressionFilter::IsSimpleFilterColumnRef(*children[0]);
}

class SubfieldPrunerVisitor final : public LogicalOperatorVisitor {
public:
    explicit SubfieldPrunerVisitor(ColumnBinding target) : target_(target) {
    }

    bool HasFullStructRef() const {
        return has_full_struct_ref_;
    }

    const vector<size_t> &ReferencedSubfields() const {
        return subfields_;
    }

    // Multiple references to a list can observe different fields.
    vector<const Expression *> extracts;

    void VisitExpression(unique_ptr<Expression> *expression) override {
        if (!expression || !*expression || has_full_struct_ref_) {
            return;
        }
        auto &expr = **expression;
        if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
            const auto &fn = expr.Cast<BoundFunctionExpression>();
            idx_t index;
            if (TryGetStructExtractChildIndex(fn, index) &&
                fn.GetChildren()[0]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
                const auto &col_ref = fn.GetChildren()[0]->Cast<BoundColumnRefExpression>();
                if (col_ref.Depth() == 0 && col_ref.Binding() == target_) {
                    if (std::find(subfields_.begin(), subfields_.end(), index) == subfields_.end()) {
                        subfields_.push_back(index);
                        extracts.push_back(&expr);
                    } else {
                        auto it = std::find(subfields_.begin(), subfields_.end(), index);
                        extracts[it - subfields_.begin()] = nullptr;
                    }
                    return;
                }
            }
        }
        if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
            const auto &col_ref = expr.Cast<BoundColumnRefExpression>();
            if (col_ref.Binding() == target_) {
                has_full_struct_ref_ = true;
                return;
            }
        }
        VisitExpressionChildren(expr);
    }

private:
    ColumnBinding target_;
    vector<size_t> subfields_;
    bool has_full_struct_ref_ = false;
};

// Follow a list that has exactly one consumer, the next UNNEST.
void NestedUses(LogicalOperator &op, LogicalOperator &root, const BindingUseCounter &uses,
                const vector<ColumnBinding> &exposed, const Expression *field, vector<size_t> &children) {
    if (op.type == LOGICAL_UNNEST && op.children.size() == 1) {
        auto &unnest = op.Cast<LogicalUnnest>();
        auto &input = *op.children[0];
        for (idx_t i = 0; i < unnest.expressions.size(); ++i) {
            if (unnest.expressions[i]->GetExpressionType() != ExpressionType::BOUND_UNNEST) continue;
            auto &expr = unnest.expressions[i]->Cast<BoundUnnestExpression>();
            auto *source = expr.Child().get();
            if (source->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF && input.type == LOGICAL_PROJECTION) {
                auto &proj = input.Cast<LogicalProjection>();
                const auto slot = source->Cast<BoundColumnRefExpression>().Binding();
                if (slot.table_index != proj.table_index || slot.column_index >= proj.expressions.size() ||
                    uses.CountFor(slot) != 1 || std::find(exposed.begin(), exposed.end(), slot) != exposed.end()) continue;
                source = proj.expressions[slot.column_index].get();
            }
            if (source != field || expr.GetReturnType().id() != LogicalTypeId::STRUCT) continue;
            const ColumnBinding element(unnest.unnest_index, ProjectionIndex(i));
            if (std::find(exposed.begin(), exposed.end(), element) != exposed.end()) return;
            SubfieldPrunerVisitor next(element);
            next.VisitOperator(root);
            if (!next.HasFullStructRef()) children = next.ReferencedSubfields();
            return;
        }
    }
    for (auto &child : op.children) NestedUses(*child, root, uses, exposed, field, children);
}

LogicalOperator &UnwrapStatementRoot(LogicalOperator &plan) {
    switch (plan.type) {
    case LOGICAL_EXPLAIN:
    case LOGICAL_COPY_TO_FILE:
    case LOGICAL_CREATE_TABLE:
    case LOGICAL_INSERT:
    case LOGICAL_DELETE:
    case LOGICAL_UPDATE:
    case LOGICAL_MERGE_INTO:
        if (!plan.children.empty()) {
            return *plan.children[0];
        }
        return plan;
    default:
        return plan;
    }
}

void AppendUniqueBindings(vector<ColumnBinding> &dst, const vector<ColumnBinding> &src) {
    for (const auto &b : src) {
        if (std::find(dst.begin(), dst.end(), b) == dst.end()) {
            dst.push_back(b);
        }
    }
}

void CollectPositionalBindings(LogicalOperator &op, vector<ColumnBinding> &exposed) {
    switch (op.type) {
    case LOGICAL_UNION:
    case LOGICAL_EXCEPT:
    case LOGICAL_INTERSECT:
    case LOGICAL_POSITIONAL_JOIN:
    case LOGICAL_MATERIALIZED_CTE:
    case LOGICAL_RECURSIVE_CTE:
    case LOGICAL_PIVOT:
    case LOGICAL_COPY_TO_FILE:
    case LOGICAL_CREATE_TABLE:
    case LOGICAL_INSERT:
        for (auto &child : op.children) {
            AppendUniqueBindings(exposed, child->GetColumnBindings());
        }
        break;
    case LOGICAL_DISTINCT:
        if (op.Cast<LogicalDistinct>().distinct_targets.empty() && !op.children.empty()) {
            AppendUniqueBindings(exposed, op.children[0]->GetColumnBindings());
        }
        break;
    default:
        break;
    }
    for (auto &child : op.children) {
        CollectPositionalBindings(*child, exposed);
    }
}

LogicalOperatorPtr RewriteUnnest(ClientContext &context,
                                 LogicalOperatorPtr op,
                                 const BindingUseCounter &use_counts,
                                 const vector<ColumnBinding> &exposed_bindings,
                                 vector<RewrittenUnnest> &rewritten) {
    for (idx_t c = 0; c < op->children.size(); ++c) {
        const auto old_cb = op->children[c]->GetColumnBindings();
        op->children[c] =
            RewriteUnnest(context, std::move(op->children[c]), use_counts, exposed_bindings, rewritten);
        if (!rewritten.empty()) {
            ColumnBindingRemapper remapper(rewritten);
            remapper.ApplyToOperatorExpressions(*op);
            if (op->HasProjectionMap()) {
                const auto new_cb = op->children[c]->GetColumnBindings();
                if (old_cb != new_cb) {
                    RemapOperatorProjectionMap(*op, c, old_cb, new_cb, rewritten);
                }
            }
        }
    }

    if (op->type == LOGICAL_UNNEST && op->children.size() == 1) {
        auto &unnest = op->Cast<LogicalUnnest>();
        auto *source = unnest.children[0].get();
        while (IsPassThrough(*source)) {
            source = source->children[0].get();
        }
        if (source->type != LOGICAL_GET || unnest.expressions.empty()) {
            return op;
        }
        auto &get = source->Cast<LogicalGet>();
        if (!is_table_scan(get.function) || get.bind_data == nullptr || has_ordinality(get) ||
            get.table_filters.HasMultiColumnFilters()) {
            return op;
        }
        const auto &col_ids = get.GetColumnIds();
        for (const auto &cid : col_ids) {
            if (cid.HasPrimaryIndex() &&
                cid.GetPrimaryIndex() == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
                return op;
            }
        }

        // Each alias must be consumed by the next link only. Resolve the
        // entire zip before changing any bindings or the reader's schema.
        const auto bindings = get.GetColumnBindings();
        vector<UnnestColumn> columns;
        vector<vector<BoundColumnRefExpression *>> aliases;
        for (const auto &expr : unnest.expressions) {
            if (expr->GetExpressionType() != ExpressionType::BOUND_UNNEST) {
                return op;
            }
            auto &bound = expr->Cast<BoundUnnestExpression>();
            auto *value = bound.Child().get();
            auto *node = unnest.children[0].get();
            vector<BoundColumnRefExpression *> chain;
            while (true) {
                if (value->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                    return op;
                }
                auto &ref = value->Cast<BoundColumnRefExpression>();
                const auto slot = ref.Binding();
                if (ref.Depth() != 0 || use_counts.CountFor(slot) != 1 ||
                    std::find(exposed_bindings.begin(), exposed_bindings.end(), slot) != exposed_bindings.end()) {
                    return op;
                }
                chain.push_back(&ref);
                if (node == source) {
                    break;
                }
                auto &proj = node->Cast<LogicalProjection>();
                if (slot.table_index != proj.table_index || slot.column_index >= proj.expressions.size()) {
                    return op;
                }
                value = proj.expressions[slot.column_index].get();
                node = proj.children[0].get();
            }
            if (chain.size() > 1 && !duckdb_vx_scan_rows(table_scan_ffi_bind(get.bind_data.get()))) {
                return op;
            }
            const auto binding = chain.back()->Binding();
            const idx_t slot = binding.column_index;
            if (binding.table_index != get.table_index || slot >= col_ids.size() ||
                !col_ids[slot].HasPrimaryIndex() || col_ids[slot].HasChildren() ||
                std::find(bindings.begin(), bindings.end(), binding) == bindings.end() ||
                !CanClearListColumnTableFilter(get, ProjectionIndex(slot))) {
                return op;
            }
            // IS NOT NULL on a parent list can drop a row needed by a sibling.
            if (unnest.expressions.size() > 1 && get.table_filters.HasFilter(ProjectionIndex(slot))) {
                return op;
            }
            const idx_t storage = col_ids[slot].GetPrimaryIndex();
            if (storage >= get.returned_types.size()) {
                return op;
            }
            for (idx_t j = 0; j < col_ids.size(); ++j) {
                if (j != slot && col_ids[j].HasPrimaryIndex() && col_ids[j].GetPrimaryIndex() == storage) {
                    return op;
                }
            }
            columns.push_back({slot, storage, bound.GetReturnType()});
            aliases.push_back(std::move(chain));
        }

        if (!unnest_pushdown(get, columns)) {
            return op;
        }
        // A parent position no longer uniquely identifies an output row.
        get.function.late_materialization = false;
        for (idx_t i = 0; i < columns.size(); ++i) {
            const auto &col = columns[i];
            if (get.table_filters.HasFilter(ProjectionIndex(col.slot))) {
                get.table_filters.RemoveFilterByColumnIndex(ProjectionIndex(col.slot));
            }
            const auto output = aliases[i].front()->Binding();
            for (auto *alias : aliases[i]) {
                alias->SetReturnType(col.element);
            }
            rewritten.push_back(RewrittenUnnest {unnest.unnest_index, i, output.table_index,
                                                 output.column_index, col.storage, col.element, &get});
        }
        (void)context;
        return std::move(unnest.children[0]);
    }

    if (op->type == LOGICAL_FILTER && op->children.size() == 1) {
        auto *source = op->children[0].get();
        const auto *proj = IsPassThrough(*source) ? &source->Cast<LogicalProjection>() : nullptr;
        while (IsPassThrough(*source)) {
            source = source->children[0].get();
        }
        if (source->type != LOGICAL_GET) {
            return op;
        }
        auto &get = source->Cast<LogicalGet>();
        const bool is_rewritten_get = std::any_of(
            rewritten.begin(), rewritten.end(), [&](const RewrittenUnnest &r) { return r.get_ptr == &get; });
        if (!is_rewritten_get) {
            if (is_scandal_scan(get.function)) {
                SeparateGuards(op->Cast<LogicalFilter>());
            }
            return op;
        }

        auto &filter = op->Cast<LogicalFilter>();
        filter.SplitPredicates();
        for (auto it = filter.expressions.begin(); it != filter.expressions.end();) {
            if (IsSafeFilterConjunct(**it)) {
                auto copy = (*it)->Copy();
                if (InlineProjectionRefs(copy, proj, get) && unnest_pushdown_filter(get, *copy)) {
                    it = filter.expressions.erase(it);
                    continue;
                }
            }
            ++it;
        }

        if (filter.expressions.empty()) {
            if (!filter.HasProjectionMap()) {
                return std::move(filter.children[0]);
            }
            if (proj) {
                // The map indexes projection outputs, not scan slots.
                filter.expressions.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
                return op;
            }
            const auto cur_bindings = get.GetColumnBindings();
            vector<ProjectionIndex> next_proj;
            next_proj.reserve(filter.projection_map.size());
            bool valid_proj = !filter.projection_map.empty();
            for (const auto &p : filter.projection_map) {
                if (p >= cur_bindings.size()) {
                    valid_proj = false;
                    break;
                }
                const ProjectionIndex mapped_col_idx = cur_bindings[p].column_index;
                if (std::find(next_proj.begin(), next_proj.end(), mapped_col_idx) != next_proj.end()) {
                    valid_proj = false;
                    break;
                }
                next_proj.push_back(mapped_col_idx);
            }
            if (valid_proj) {
                get.projection_ids = std::move(next_proj);
                return std::move(filter.children[0]);
            }
            filter.expressions.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
        }
    }

    return op;
}

} // namespace

LogicalOperatorPtr TryPushdownUnnest(ClientContext &context, LogicalOperatorPtr plan) {
    BindingUseCounter use_counts;
    use_counts.VisitOperator(*plan);
    vector<ColumnBinding> exposed_bindings = UnwrapStatementRoot(*plan).GetColumnBindings();
    CollectPositionalBindings(*plan, exposed_bindings);

    vector<RewrittenUnnest> rewritten;
    plan = RewriteUnnest(context, std::move(plan), use_counts, exposed_bindings, rewritten);
    if (rewritten.empty()) {
        return plan;
    }

    const auto root_bindings = UnwrapStatementRoot(*plan).GetColumnBindings();
    AppendUniqueBindings(exposed_bindings, root_bindings);
    for (const auto &r : rewritten) {
        if (r.elem_type.id() != LogicalTypeId::STRUCT || r.unnest_slot != 0) {
            continue;
        }
        const ColumnBinding target(r.get_table_index, r.get_col_idx);
        if (std::find(exposed_bindings.begin(), exposed_bindings.end(), target) != exposed_bindings.end()) {
            continue;
        }
        SubfieldPrunerVisitor pruner(target);
        pruner.VisitOperator(*plan);
        if (!pruner.HasFullStructRef()) {
            vector<size_t> tree;
            for (idx_t i = 0; i < pruner.extracts.size(); ++i) {
                vector<size_t> children;
                auto *expr = pruner.extracts[i];
                if (expr && expr->GetReturnType().id() == LogicalTypeId::LIST) {
                    NestedUses(*plan, *plan, use_counts, exposed_bindings, expr, children);
                }
                tree.push_back(pruner.ReferencedSubfields()[i]);
                tree.push_back(children.size());
                tree.insert(tree.end(), children.begin(), children.end());
            }
            unnest_set_projected_subfields(*r.get_ptr, tree);
        }
    }

    plan->ResolveOperatorTypes();
    return plan;
}
