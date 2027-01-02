// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
#pragma once
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"

using namespace duckdb;


// Rebinds overridden spatial calls in join conditions back to spatial's original, so spatial's
// own machinery handles joins. Filters are left untouched: they keep the override and push to
// ScanDAL scans.
struct SpatialOverrideRestore final : LogicalOperatorVisitor {
    ClientContext &context;

    explicit SpatialOverrideRestore(ClientContext &context);
    void VisitOperator(LogicalOperator &op) override;
    unique_ptr<Expression> VisitReplace(BoundFunctionExpression &expr, unique_ptr<Expression> *ptr) override;
};

/// Rebind overridden spatial calls in join conditions to spatial's originals.
void RestoreSpatialOverrides(ClientContext &context, LogicalOperator &plan);
