// SPDX-License-Identifier: Apache-2.0
#include "scalar.hpp"
#include "expr.h"
#include "error.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

using namespace duckdb;

thread_local ScalarScope *ScalarScope::active = nullptr;

namespace {

// SQLNULL has no vector importer, including as a nested child.
bool Representable(const LogicalType &type) {
    if (type.id() == LogicalTypeId::SQLNULL) return false;
    if (type.IsNested()) {
        for (const auto &child : LogicalType::GetNamedChildTypes(type)) {
            if (!Representable(child.second)) return false;
        }
    }
    return true;
}

struct Inputs {
    vector<unique_ptr<Expression>> columns;
    vector<duckdb_vx_expr> refs;
    MemoryStream bytes;

    bool Remap(unique_ptr<Expression> &node, bool lambda = false) {
        switch (node->GetExpressionClass()) {
        case ExpressionClass::BOUND_COLUMN_REF: {
            auto &col = node->Cast<BoundColumnRefExpression>();
            if (lambda || col.Depth()) return false;
            idx_t index = 0;
            while (index < columns.size() && !columns[index]->Equals(col)) index++;
            auto ref = make_uniq<BoundReferenceExpression>(col.GetReturnType(), index);
            if (index == columns.size()) {
                refs.push_back(reinterpret_cast<duckdb_vx_expr>(node.get()));
                columns.push_back(std::move(node));
            }
            node = std::move(ref);
            return true;
        }
        case ExpressionClass::BOUND_REF:
            // Lambda parameters and captures address a separate chunk.
            return lambda;
        case ExpressionClass::BOUND_LAMBDA: {
            // DuckDB's mutable child iterator skips the lambda body.
            auto &bound = node->Cast<BoundLambdaExpression>();
            for (auto &capture : bound.CapturesMutable()) {
                if (!Remap(capture, lambda)) return false;
            }
            auto &body = bound.LambdaExprMutable();
            return body && Remap(body, true);
        }
        case ExpressionClass::BOUND_FUNCTION:
            if (node->Cast<BoundFunctionExpression>().RequiresOrderedExecution()) return false;
            break;
        case ExpressionClass::BOUND_OPERATOR:
        case ExpressionClass::BOUND_CASE:
        case ExpressionClass::BOUND_CONJUNCTION:
        case ExpressionClass::BOUND_CONSTANT:
            break;
        default:
            return false;
        }
        bool ok = true;
        ExpressionIterator::EnumerateChildren(*node, [&](unique_ptr<Expression> &child) {
            ok = ok && Remap(child, lambda);
        });
        return ok;
    }
};

// A null input must also protect every throwing subtree. For example,
// CAST(x AS TINYINT) = 1 is safe on null x, but CAST(y AS TINYINT) = x
// can still throw. Lambda references belong to a different chunk.
void CollectInputs(const Expression &expr, unordered_set<idx_t> &refs) {
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) return;
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
        refs.insert(expr.Cast<BoundReferenceExpression>().Index());
    }
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { CollectInputs(child, refs); });
}

bool Strict(const Expression &expr, idx_t inputs) {
    if (!expr.PropagatesNullValues()) return false;
    bool safe = true;
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
        if (!safe || !child.CanThrow()) return;
        unordered_set<idx_t> refs;
        CollectInputs(child, refs);
        safe = refs.size() == inputs && Strict(child, inputs);
    });
    return safe;
}

void CheckInputs(const Expression &expr, const DataChunk &input) {
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) return;
    if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
        const auto i = expr.Cast<BoundReferenceExpression>().Index();
        if (i >= input.ColumnCount() || expr.GetReturnType() != input.data[i].GetType()) {
            throw InvalidInputException("DuckDB scalar input changed");
        }
    }
    ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { CheckInputs(child, input); });
}

} // namespace

extern "C" bool duckdb_vx_type_matches(duckdb_logical_type actual, duckdb_logical_type expected) {
    auto &type = *reinterpret_cast<LogicalType *>(actual);
    auto &emitted = *reinterpret_cast<LogicalType *>(expected);
    return type.EqualsIncludingCollation(emitted) && Representable(type);
}

extern "C" void *duckdb_vx_scalar_bind(duckdb_vx_expr raw, duckdb_vx_scalar *out) {
    try {
        auto &original = *reinterpret_cast<Expression *>(raw);
        if (string(DuckDB::LibraryVersion()) != "v2.0.0" || !original.IsConsistent() ||
            original.IsVolatile() || original.HasParameter()) return nullptr;

        auto inputs = make_uniq<Inputs>();
        auto expr = original.Copy();
        if (!inputs->Remap(expr) || inputs->columns.empty()) return nullptr;
        BinarySerializer::Serialize(*expr, inputs->bytes);
        *out = {inputs->refs.data(), inputs->refs.size(), inputs->bytes.GetData(),
                inputs->bytes.GetPosition(), expr->CanThrow(), Strict(*expr, inputs->refs.size())};
        return inputs.release();
    } catch (...) {
        // Non-serializable expressions must stay in the original DuckDB plan.
        return nullptr;
    }
}

extern "C" void duckdb_vx_scalar_free(void *ptr) {
    delete static_cast<Inputs *>(ptr);
}

extern "C" duckdb_state duckdb_vx_scalar_execute(const uint8_t *bytes, size_t len, duckdb_data_chunk chunk,
                                                  duckdb_vector target, bool can_throw, bool strict,
                                                  duckdb_vx_error *error) {
    auto status = TryWrap(error, [&]() {
        if (!ScalarScope::active) throw InvalidInputException("DuckDB scalar outside its scan");
        auto &scope = *ScalarScope::active;
        string key(reinterpret_cast<const char *>(bytes), len);
        try {
            scope.context.InterruptCheck();
            auto &input = *reinterpret_cast<DataChunk *>(chunk);
            auto &output = *reinterpret_cast<Vector *>(target);
            auto &call = scope.worker.calls[key];
            if (!call.executor) {
                MemoryStream stream(const_cast<uint8_t *>(bytes), len);
                bound_parameter_map_t parameters;
                auto expr = BinaryDeserializer::Deserialize<Expression>(stream, scope.context, parameters);
                CheckInputs(*expr, input);
                if (!expr->IsConsistent() || expr->IsVolatile() || expr->HasParameter()) {
                    throw InvalidInputException("DuckDB scalar binding changed");
                }
                call.can_throw = expr->CanThrow();
                call.strict = Strict(*expr, input.ColumnCount());
                call.expression = std::move(expr);
                call.executor = make_uniq<ExpressionExecutor>(scope.context, *call.expression);
            }
            if (call.expression->GetReturnType() != output.GetType() || call.can_throw != can_throw ||
                call.strict != strict) {
                throw InvalidInputException("DuckDB scalar signature changed");
            }
            call.executor->ExecuteExpression(input, output);
            output.Flatten();
        } catch (const std::exception &ex) {
            // The scan can retry a failed guarded expression on a subset.
            scope.worker.calls.erase(key);
            ErrorData failure(ex);
            auto &message = failure.RawMessage();
            *error = duckdb_vx_error_create(message.data(), message.size(), static_cast<uint8_t>(failure.Type()));
        }
    });
    return *error ? DuckDBError : status;
}
