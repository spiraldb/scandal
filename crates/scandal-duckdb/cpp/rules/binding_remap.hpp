// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

using LogicalOperatorPtr = unique_ptr<LogicalOperator>;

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
    AggBindingRemapper(vector<BindingRemap> remaps, vector<ColumnRemap> col_remaps);

    void Apply(LogicalOperator &root);

protected:
    unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override;

private:
    vector<BindingRemap> remaps_;
    vector<ColumnRemap> col_remaps_;
};

bool IsBuiltinAggregate(const BoundAggregateExpression &bound_aggr);

bool InlineProjectionRefs(unique_ptr<Expression> &expr,
                          const LogicalProjection *proj,
                          const LogicalGet &get);

} // namespace duckdb
