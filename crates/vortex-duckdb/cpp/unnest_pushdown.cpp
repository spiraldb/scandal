// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#include "unnest_pushdown.hpp"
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

#include <algorithm>

using enum LogicalOperatorType;

extern "C" bool duckdb_vx_scan_v3_opt();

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

class FilterAliasNormalizer final : public LogicalOperatorVisitor {
public:
    explicit FilterAliasNormalizer(const LogicalGet &get)
        : get_(get), mf_bind_(get.bind_data->Cast<MultiFileBindData>()) {
    }

    bool Normalize(unique_ptr<Expression> &expr) {
        VisitExpression(&expr);
        return valid_ && seen_col_ref_;
    }

protected:
    unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override {
        if (!valid_) {
            return nullptr;
        }
        if (expr.Depth() != 0 || expr.Binding().table_index != get_.table_index) {
            valid_ = false;
            return nullptr;
        }
        const idx_t col_ids_idx = expr.Binding().column_index;
        const auto &col_ids = get_.GetColumnIds();
        if (col_ids_idx >= col_ids.size() || !col_ids[col_ids_idx].HasPrimaryIndex() ||
            col_ids[col_ids_idx].HasChildren()) {
            valid_ = false;
            return nullptr;
        }
        const idx_t storage_idx = col_ids[col_ids_idx].GetPrimaryIndex();
        if (IsVirtualColumn(storage_idx) || storage_idx >= get_.names.size() ||
            SkipMultiFileReaderColumn(storage_idx,
                                      mf_bind_.reader_bind.filename_idx,
                                      mf_bind_.reader_bind.hive_partitioning_indexes)) {
            valid_ = false;
            return nullptr;
        }
        expr.SetAlias(get_.names[storage_idx]);
        seen_col_ref_ = true;
        return nullptr;
    }

private:
    const LogicalGet &get_;
    const MultiFileBindData &mf_bind_;
    bool valid_ = true;
    bool seen_col_ref_ = false;
};

bool IsSafeFilterConjunct(const Expression &expr) {
    return !expr.HasSubquery() && !expr.IsAggregate() && !expr.IsWindow() && !expr.HasParameter() &&
           !expr.IsVolatile() && !expr.CanThrow();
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
            unnest.expressions[0]->GetExpressionType() != ExpressionType::BOUND_UNNEST ||
            unnest.children[0]->type != LOGICAL_GET) {
            return op;
        }

        auto &get = unnest.children[0]->Cast<LogicalGet>();
        if (!is_vortex_scan(get.function) || get.bind_data == nullptr || get.ordinality_idx.IsValid() ||
            get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY ||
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
        if (bound_unnest.Child()->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
            return op;
        }
        const auto &col_ref = bound_unnest.Child()->Cast<BoundColumnRefExpression>();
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
        if (get.table_filters.HasFilter(ProjectionIndex(col_ids_idx))) {
            get.table_filters.RemoveFilterByColumnIndex(ProjectionIndex(col_ids_idx));
        }

        rewritten.push_back(RewrittenUnnest {unnest.unnest_index,
                                             get.table_index,
                                             col_ref.Binding().column_index,
                                             storage_idx,
                                             list_col_name,
                                             elem_type,
                                             &get});
        (void)context;
        return std::move(unnest.children[0]);
    }

    if (op->type == LOGICAL_FILTER && op->children.size() == 1 && op->children[0]->type == LOGICAL_GET) {
        auto &get = op->children[0]->Cast<LogicalGet>();
        const bool is_rewritten_get = std::any_of(
            rewritten.begin(), rewritten.end(), [&](const RewrittenUnnest &r) { return r.get_ptr == &get; });
        if (!is_rewritten_get) {
            return op;
        }

        auto &filter = op->Cast<LogicalFilter>();
        filter.SplitPredicates();
        for (auto it = filter.expressions.begin(); it != filter.expressions.end();) {
            if (IsSafeFilterConjunct(**it)) {
                auto copy = (*it)->Copy();
                FilterAliasNormalizer normalizer(get);
                if (normalizer.Normalize(copy) && unnest_pushdown_filter(get, *copy)) {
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
    if (!duckdb_vx_scan_v3_opt()) {
        return plan;
    }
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
