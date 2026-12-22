// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once

#include "rules/binding_remap.hpp"

namespace duckdb {

LogicalOperatorPtr TryReplaceAggregate(ClientContext &context, LogicalOperatorPtr op);

} // namespace duckdb
