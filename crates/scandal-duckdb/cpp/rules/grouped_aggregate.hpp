// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/optimizer/optimizer.hpp"
#include "rules/binding_remap.hpp"

namespace duckdb {

void RegisterAverageFinalizer(DatabaseInstance &db);

struct AggregateInput {
    const LogicalProjection *projection = nullptr;
    idx_t start = 0;
    idx_t end = DConstants::INVALID_INDEX;
    vector<unique_ptr<Expression>> predicates;

    LogicalGet *Find(const LogicalOperator &parent);
};

bool TryPushdownGroupedAggregate(ClientContext &context,
                                 Optimizer &optimizer,
                                 LogicalOperatorPtr &op,
                                 vector<BindingRemap> &remaps, bool before_split);

} // namespace duckdb
