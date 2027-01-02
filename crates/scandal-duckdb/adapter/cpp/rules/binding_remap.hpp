// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {
void plan_projections(LogicalOperator &plan);
bool BuiltinsOnly(const Expression &expr);

using LogicalOperatorPtr = unique_ptr<LogicalOperator>;
void reuse_filter_outputs(LogicalOperatorPtr &plan);


struct ColumnRemap {
    ColumnBinding from;
    ColumnBinding to;
};

class AggBindingRemapper final : public LogicalOperatorVisitor {
public:
    AggBindingRemapper(vector<ColumnRemap> col_remaps);

    void Apply(LogicalOperator &root);

protected:
    unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override;

private:
    vector<ColumnRemap> col_remaps_;
};

bool IsBuiltinAggregate(const BoundAggregateExpression &bound_aggr);

bool InlineProjectionRefs(unique_ptr<Expression> &expr,
                          const LogicalProjection *proj,
                          const LogicalGet &get, bool allow_struct = false);

} // namespace duckdb
