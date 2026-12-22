// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "duckdb/optimizer/optimizer.hpp"
#include "rules/binding_remap.hpp"

namespace duckdb {

bool TryPushdownGroupedAggregate(ClientContext &context,
                                 Optimizer &optimizer,
                                 LogicalOperatorPtr &op,
                                 vector<BindingRemap> &remaps);

} // namespace duckdb
