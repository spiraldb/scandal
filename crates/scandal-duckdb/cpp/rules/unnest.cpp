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

extern "C" bool duckdb_vx_scan_rows(const void *bind);

#include <algorithm>

using enum LogicalOperatorType;

namespace {

struct RewrittenUnnest {
    TableIndex unnest_index;
    TableIndex get_table_index;
    ProjectionIndex get_col_idx;
    idx_t storage_idx;
    string list_col_name;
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
        if (binding.table_index == r.unnest_index && binding.column_index == 0) {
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
            if (binding.table_index == r.unnest_index && binding.column_index == 0) {
                return make_uniq<BoundColumnRefExpression>(Identifier(r.list_col_name),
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
    SubfieldPrunerVisitor(ColumnBinding target, const LogicalType &struct_type)
        : target_(target), struct_type_(struct_type) {
    }

    bool HasFullStructRef() const {
        return has_full_struct_ref_;
    }

    const vector<string> &ReferencedSubfields() const {
        return subfields_;
    }

    void VisitExpression(unique_ptr<Expression> *expression) override {
        if (!expression || !*expression || has_full_struct_ref_) {
            return;
        }
        auto &expr = **expression;
        if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
            const auto &fn = expr.Cast<BoundFunctionExpression>();
            if (fn.Function().GetName() == "struct_extract" && fn.GetChildren().size() == 2 &&
                fn.GetChildren()[0]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
                fn.GetChildren()[1]->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
                const auto &col_ref = fn.GetChildren()[0]->Cast<BoundColumnRefExpression>();
                const auto &key_const = fn.GetChildren()[1]->Cast<BoundConstantExpression>();
                if (col_ref.Depth() == 0 && col_ref.Binding() == target_ &&
                    !key_const.GetValue().IsNull() &&
                    key_const.GetValue().type().id() == LogicalTypeId::VARCHAR) {
                    RecordSubfield(StringValue::Get(key_const.GetValue()));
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
    void RecordSubfield(const string &raw_name) {
        string resolved = raw_name;
        for (const auto &child : StructType::GetChildTypes(struct_type_)) {
            const auto &child_name = child.first.GetIdentifierName();
            if (StringUtil::CIEquals(child_name, raw_name)) {
                resolved = child_name;
                break;
            }
        }
        if (std::find(subfields_.begin(), subfields_.end(), resolved) == subfields_.end()) {
            subfields_.push_back(std::move(resolved));
        }
    }

    ColumnBinding target_;
    const LogicalType &struct_type_;
    vector<string> subfields_;
    bool has_full_struct_ref_ = false;
};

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
        if (unnest.expressions.size() != 1 ||
            unnest.expressions[0]->GetExpressionType() != ExpressionType::BOUND_UNNEST) {
            return op;
        }

        // Views leave pass-through projections between UNNEST and its scan.
        // Every alias of the list must be consumed solely by the next link.
        auto *source = unnest.children[0].get();
        auto *value = unnest.expressions[0]->Cast<BoundUnnestExpression>().Child().get();
        vector<BoundColumnRefExpression *> aliases;
        while (IsPassThrough(*source)) {
            auto &proj = source->Cast<LogicalProjection>();
            if (value->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
                return op;
            }
            auto &ref = value->Cast<BoundColumnRefExpression>();
            const auto slot = ref.Binding();
            if (ref.Depth() != 0 || slot.table_index != proj.table_index ||
                slot.column_index >= proj.expressions.size() || use_counts.CountFor(slot) != 1 ||
                std::find(exposed_bindings.begin(), exposed_bindings.end(), slot) != exposed_bindings.end()) {
                return op;
            }
            aliases.push_back(&ref);
            value = proj.expressions[slot.column_index].get();
            source = proj.children[0].get();
        }
        if (source->type != LOGICAL_GET) {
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

        const auto &bound_unnest = unnest.expressions[0]->Cast<BoundUnnestExpression>();
        if (!aliases.empty() && !duckdb_vx_scan_rows(table_scan_ffi_bind(get.bind_data.get()))) {
            return op;
        }
        if (value->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
            return op;
        }
        auto &col_ref = value->Cast<BoundColumnRefExpression>();
        if (col_ref.Depth() != 0 || col_ref.Binding().table_index != get.table_index ||
            use_counts.CountFor(col_ref.Binding()) != 1 ||
            std::find(exposed_bindings.begin(), exposed_bindings.end(), col_ref.Binding()) !=
                exposed_bindings.end()) {
            return op;
        }

        const idx_t col_ids_idx = col_ref.Binding().column_index;
        if (col_ids_idx >= col_ids.size() || !col_ids[col_ids_idx].HasPrimaryIndex() ||
            col_ids[col_ids_idx].HasChildren()) {
            return op;
        }
        const auto get_bindings = get.GetColumnBindings();
        if (std::find(get_bindings.begin(), get_bindings.end(), col_ref.Binding()) == get_bindings.end()) {
            return op;
        }
        if (!CanClearListColumnTableFilter(get, ProjectionIndex(col_ids_idx))) {
            return op;
        }

        const idx_t storage_idx = col_ids[col_ids_idx].GetPrimaryIndex();
        if (storage_idx >= get.names.size()) {
            return op;
        }
        for (idx_t j = 0; j < col_ids.size(); ++j) {
            if (j != col_ids_idx && col_ids[j].HasPrimaryIndex() && col_ids[j].GetPrimaryIndex() == storage_idx) {
                return op;
            }
        }
        const string list_col_name = get.names[storage_idx].GetIdentifierName();
        const LogicalType elem_type = bound_unnest.GetReturnType();

        if (!unnest_pushdown(get, col_ids_idx, storage_idx, list_col_name.c_str(), elem_type)) {
            return op;
        }
        // A parent position no longer uniquely identifies an output row.
        get.function.late_materialization = false;
        if (get.table_filters.HasFilter(ProjectionIndex(col_ids_idx))) {
            get.table_filters.RemoveFilterByColumnIndex(ProjectionIndex(col_ids_idx));
        }

        aliases.push_back(&col_ref);
        const auto output = aliases.front()->Binding();
        for (auto *alias : aliases) {
            alias->SetReturnType(elem_type);
        }
        rewritten.push_back(RewrittenUnnest {unnest.unnest_index,
                                             output.table_index,
                                             output.column_index,
                                             storage_idx,
                                             list_col_name,
                                             elem_type,
                                             &get});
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
    for (const auto &r : rewritten) {
        if (r.elem_type.id() != LogicalTypeId::STRUCT) {
            continue;
        }
        const ColumnBinding target(r.get_table_index, r.get_col_idx);
        if (std::find(root_bindings.begin(), root_bindings.end(), target) != root_bindings.end()) {
            continue;
        }
        SubfieldPrunerVisitor pruner(target, r.elem_type);
        pruner.VisitOperator(*plan);
        if (!pruner.HasFullStructRef()) {
            unnest_set_projected_subfields(*r.get_ptr, pruner.ReferencedSubfields());
        }
    }

    plan->ResolveOperatorTypes();
    return plan;
}
