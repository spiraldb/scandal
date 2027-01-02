// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/optimizer/optimizer.hpp"
#include "rules/binding_remap.hpp"

namespace duckdb {

void RegisterMergeAggregates(DatabaseInstance &db);

struct AggregateInput {
    const LogicalProjection *projection = nullptr;
    idx_t start = 0;
    idx_t end = DConstants::INVALID_INDEX;
    vector<unique_ptr<Expression>> predicates;

    LogicalGet *Find(LogicalOperator &parent, optional_ptr<ExpressionRewriter> rewriter = nullptr);
};

bool TryPushdownGroupedAggregate(Optimizer &optimizer,
                                 LogicalOperatorPtr &op,
                                 bool before_split, const Expression *having);

} // namespace duckdb
