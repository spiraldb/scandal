// Link with cpp/expr.cpp and DuckDB. Test the class seen by every Rust conversion.
#include "expr.h"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include <iostream>

using namespace duckdb;

int main() {
    ScalarFunction definition("strlen", {LogicalType::VARCHAR}, LogicalType::BIGINT, nullptr);
    vector<unique_ptr<Expression>> args;
    args.push_back(make_uniq<BoundConstantExpression>(Value("abc")));
    BoundFunctionExpression call(BoundScalarFunction(definition), std::move(args), nullptr);
    ScalarFunction parent("abs", {LogicalType::BIGINT}, LogicalType::BIGINT, nullptr);
    auto kind = [](Expression &expr) {
        return duckdb_vx_expr_get_class(reinterpret_cast<duckdb_vx_expr>(&expr));
    };
    bool failed = false;
    for (auto stability : {FunctionStability::CONSISTENT, FunctionStability::VOLATILE,
                           FunctionStability::CONSISTENT_WITHIN_QUERY}) {
        call.FunctionMutable().SetStability(stability);
        vector<unique_ptr<Expression>> children;
        children.push_back(call.Copy());
        BoundFunctionExpression outer(BoundScalarFunction(parent), std::move(children), nullptr);
        auto expected = stability == FunctionStability::CONSISTENT ? DUCKDB_VX_EXPR_CLASS_BOUND_FUNCTION
                                                                 : DUCKDB_VX_EXPR_CLASS_INVALID;
        if (kind(call) != expected || kind(outer) != expected) {
            std::cerr << "wrong admission for bound stability " << int(stability) << std::endl;
            failed = true;
        }
    }
    call.FunctionMutable().SetStability(FunctionStability::CONSISTENT);
    call.FunctionMutable().SetFallible();
    if (kind(call) != DUCKDB_VX_EXPR_CLASS_INVALID) {
        std::cerr << "admitted a throwing function" << std::endl;
        failed = true;
    }
    return failed;
}
