// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "expr.h"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"

using namespace duckdb;

extern "C" const char *duckdb_vx_sfunc_name(duckdb_vx_sfunc ffi_func) {
    if (!ffi_func) {
        return nullptr;
    }
    auto func = reinterpret_cast<BoundScalarFunction *>(ffi_func);
    return func->GetName().GetIdentifierName().c_str();
}

extern "C" const char *duckdb_vx_agg_func_name(duckdb_vx_agg_func ffi) {
    D_ASSERT(ffi);
    return reinterpret_cast<BoundAggregateFunction *>(ffi)->GetName().GetIdentifierName().c_str();
}

extern "C" const char *duckdb_vx_expr_to_string(duckdb_vx_expr ffi_expr) {
    if (!ffi_expr) {
        return nullptr;
    }
    auto expr = reinterpret_cast<Expression *>(ffi_expr);
    auto str = expr->ToString();
    auto result = static_cast<char *>(duckdb_malloc(str.size() + 1));
    memcpy(result, str.c_str(), str.size() + 1);
    return result;
}

extern "C" void duckdb_vx_destroy_expr(duckdb_vx_expr *ffi_expr) {
    auto expr = reinterpret_cast<Expression *>(ffi_expr);
    delete expr;
    memset(ffi_expr, 0, sizeof(duckdb_vx_expr));
}

extern "C" duckdb_vx_expr_class duckdb_vx_expr_get_class(duckdb_vx_expr ffi_expr) {
    if (!ffi_expr) {
        return DUCKDB_VX_EXPR_CLASS_INVALID;
    }
    auto expr = reinterpret_cast<Expression *>(ffi_expr);
    // All conversions, including projection shortcuts, ask for the class first.
    // IsConsistent walks the children and checks the bound function's stability.
    // A query-stable call can enter only after DuckDB folds it to a constant.
    if (!expr->IsConsistent()) {
        return DUCKDB_VX_EXPR_CLASS_INVALID;
    }
    return static_cast<duckdb_vx_expr_class>(expr->GetExpressionClass());
}

extern "C" duckdb_logical_type duckdb_vx_expr_get_return_type(duckdb_vx_expr ffi_expr) {
    D_ASSERT(ffi_expr);
    auto expr = reinterpret_cast<Expression *>(ffi_expr);
    return reinterpret_cast<duckdb_logical_type>(const_cast<LogicalType *>(&expr->GetReturnType()));
}

extern "C" duckdb_vx_expr duckdb_vx_unary_lambda(duckdb_vx_expr raw) {
    auto &expr = *reinterpret_cast<Expression *>(raw);
    if (expr.GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) return nullptr;
    auto &lambda = expr.Cast<BoundLambdaExpression>();
    if (lambda.ParameterCount() != 1 || !lambda.Captures().empty()) return nullptr;
    return reinterpret_cast<duckdb_vx_expr>(lambda.LambdaExpr().get());
}

extern "C" size_t duckdb_vx_struct_index(duckdb_vx_expr expr) {
    auto &fn = reinterpret_cast<Expression *>(expr)->Cast<BoundFunctionExpression>();
    idx_t index;
    return TryGetStructExtractChildIndex(fn, index) ? index : DConstants::INVALID_INDEX;
}

extern "C" uint64_t duckdb_vx_expr_scan_column(duckdb_vx_expr ffi_expr) {
    auto &binding = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundColumnRefExpression>().Binding();
    if (binding.table_index.IsValid() || !binding.column_index.IsValid()) return DConstants::INVALID_INDEX;
    return binding.column_index.GetIndex();
}

extern "C" duckdb_value duckdb_vx_expr_bound_constant_get_value(duckdb_vx_expr ffi_expr) {
    if (!ffi_expr) {
        return nullptr;
    }
    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundConstantExpression>();
    return reinterpret_cast<duckdb_value>(const_cast<Value *>(&expr.GetValue()));
}

extern "C" void duckdb_vx_expr_get_bound_comparison(duckdb_vx_expr ffi_expr,
                                                    duckdb_vx_expr_bound_comparison *out) {
    if (!ffi_expr || !out) {
        return;
    }
    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundFunctionExpression>();
    out->left = reinterpret_cast<duckdb_vx_expr>(BoundComparisonExpression::LeftMutable(expr).get());
    out->right = reinterpret_cast<duckdb_vx_expr>(BoundComparisonExpression::RightMutable(expr).get());
    out->type = static_cast<duckdb_vx_expr_type>(expr.GetExpressionType());
}

extern "C" duckdb_vx_expr duckdb_vx_expr_get_bound_optional(duckdb_vx_expr ffi) {
    D_ASSERT(ffi);
    auto &expr = reinterpret_cast<Expression *>(ffi)->Cast<BoundFunctionExpression>();
    const Identifier &name = expr.Function().GetName();
    // In DuckDB an optional filter may have no bind info.
    // See optimizer/expression_heuristics.cpp as an example.
    if (!expr.BindInfo()) {
        return nullptr;
    }
    if (name == OptionalFilterScalarFun::NAME) {
        auto &data = expr.BindInfo()->Cast<OptionalFilterFunctionData>();
        return reinterpret_cast<duckdb_vx_expr>(data.child_filter_expr.get());
    }
    if (name == SelectivityOptionalFilterScalarFun::NAME) {
        auto &data = expr.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
        return reinterpret_cast<duckdb_vx_expr>(data.child_filter_expr.get());
    }
    return nullptr;
}

extern "C" bool duckdb_vx_expr_is_optional_filter(duckdb_vx_expr ffi_expr) {
    D_ASSERT(ffi_expr);
    return ExpressionFilter::IsOptionalExpression(*reinterpret_cast<Expression *>(ffi_expr));
}

extern "C" bool duckdb_vx_expr_is_comparison(duckdb_vx_expr ffi_expr) {
    D_ASSERT(ffi_expr);
    return BoundComparisonExpression::IsComparison(*reinterpret_cast<Expression *>(ffi_expr));
}

extern "C" bool duckdb_vx_expr_is_between(duckdb_vx_expr ffi_expr) {
    D_ASSERT(ffi_expr);
    auto expr = reinterpret_cast<Expression *>(ffi_expr);
    return expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           expr->GetExpressionType() == ExpressionType::COMPARE_BETWEEN;
}

extern "C" bool duckdb_vx_expr_is_cast(duckdb_vx_expr ffi_expr) {
    D_ASSERT(ffi_expr);
    return BoundCastExpression::IsCast(*reinterpret_cast<Expression *>(ffi_expr));
}

extern "C" void duckdb_vx_expr_get_bound_conjunction(duckdb_vx_expr ffi_expr,
                                                     duckdb_vx_expr_bound_conjunction *out) {
    if (!ffi_expr || !out) {
        return;
    }

    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundConjunctionExpression>();
    out->children_count = expr.GetChildrenMutable().size();
    out->children = reinterpret_cast<duckdb_vx_expr *>(expr.GetChildrenMutable().data());
    out->type = static_cast<duckdb_vx_expr_type>(expr.GetExpressionType());
}

extern "C" void duckdb_vx_expr_get_bound_between(duckdb_vx_expr ffi_expr, duckdb_vx_expr_bound_between *out) {
    if (!ffi_expr || !out) {
        return;
    }
    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundFunctionExpression>();
    out->input = reinterpret_cast<duckdb_vx_expr>(BoundBetweenExpression::InputMutable(expr).get());
    out->lower = reinterpret_cast<duckdb_vx_expr>(BoundBetweenExpression::LowerBoundMutable(expr).get());
    out->upper = reinterpret_cast<duckdb_vx_expr>(BoundBetweenExpression::UpperBoundMutable(expr).get());
    out->lower_inclusive = BoundBetweenExpression::LowerInclusive(expr);
    out->upper_inclusive = BoundBetweenExpression::UpperInclusive(expr);
}

extern "C" void duckdb_vx_expr_get_bound_operator(duckdb_vx_expr ffi_expr,
                                                  duckdb_vx_expr_bound_operator *out) {
    if (!ffi_expr || !out) {
        return;
    }
    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundOperatorExpression>();
    out->children_count = expr.GetChildrenMutable().size();
    out->children = reinterpret_cast<duckdb_vx_expr *>(expr.GetChildrenMutable().data());
    out->type = static_cast<duckdb_vx_expr_type>(expr.GetExpressionType());
}

extern "C" void duckdb_vx_expr_get_bound_function(duckdb_vx_expr ffi_expr,
                                                  duckdb_vx_expr_bound_function *out) {
    if (!ffi_expr || !out) {
        return;
    }
    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundFunctionExpression>();
    out->children_count = expr.GetChildrenMutable().size();
    out->children = reinterpret_cast<duckdb_vx_expr *>(expr.GetChildrenMutable().data());
    out->scalar_function = reinterpret_cast<duckdb_vx_sfunc>(&expr.FunctionMutable());
    out->bind_info = expr.BindInfoMutable().get();
}

extern "C" duckdb_vx_expr duckdb_vx_expr_get_bound_cast(duckdb_vx_expr ffi_expr, bool *can_throw) {
    D_ASSERT(ffi_expr);
    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundFunctionExpression>();
    if (BoundCastExpression::IsTryCast(expr)) {
        return nullptr;
    }
    *can_throw = expr.CanThrow();
    return reinterpret_cast<duckdb_vx_expr>(BoundCastExpression::ChildMutable(expr).get());
}

extern "C" duckdb_vx_agg_func duckdb_vx_expr_get_bound_aggregate_function(duckdb_vx_expr ffi_expr) {
    D_ASSERT(ffi_expr);
    auto &expr = reinterpret_cast<Expression *>(ffi_expr)->Cast<BoundAggregateExpression>();
    return reinterpret_cast<duckdb_vx_agg_func>(&expr.FunctionMutable());
}

extern "C" bool duckdb_vx_expr_single_case(duckdb_vx_expr ffi, duckdb_vx_expr *children) {
    if (duckdb_vx_expr_get_class(ffi) != DUCKDB_VX_EXPR_CLASS_BOUND_CASE) {
        return false;
    }
    auto &expr = reinterpret_cast<Expression *>(ffi)->Cast<BoundCaseExpression>();
    if (expr.CaseChecks().size() != 1) {
        return false;
    }
    auto &check = expr.CaseChecks().front();
    // A CASE can also be a key or a DISTINCT argument, evaluated eagerly.
    if (check.when_expr->CanThrow() || check.then_expr->CanThrow() || expr.ElseExpression()->CanThrow()) {
        return false;
    }
    children[0] = reinterpret_cast<duckdb_vx_expr>(check.when_expr.get());
    children[1] = reinterpret_cast<duckdb_vx_expr>(check.then_expr.get());
    children[2] = reinterpret_cast<duckdb_vx_expr>(expr.ElseExpression().get());
    return true;
}
