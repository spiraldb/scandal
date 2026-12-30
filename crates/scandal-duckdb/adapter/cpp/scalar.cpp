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
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

using namespace duckdb;

thread_local ScalarScope *ScalarScope::active = nullptr;

namespace {

struct Inputs {
    vector<unique_ptr<Expression>> columns;
    vector<duckdb_vx_expr> refs;
    MemoryStream bytes;

    bool Remap(unique_ptr<Expression> &node) {
        switch (node->GetExpressionClass()) {
        case ExpressionClass::BOUND_COLUMN_REF: {
            auto &col = node->Cast<BoundColumnRefExpression>();
            if (col.Depth()) return false;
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
        case ExpressionClass::BOUND_LAMBDA:
            // The lambda's positional references are local. DuckDB exposes
            // outer captures as additional arguments of its parent call.
            return true;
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
            ok = ok && Remap(child);
        });
        return ok;
    }
};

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
                inputs->bytes.GetPosition(), expr->CanThrow(), expr->PropagatesNullValues()};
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
                                                  duckdb_vector target, size_t slot, bool can_throw, bool strict,
                                                  duckdb_vx_error *error) {
    return TryWrap(error, [&]() {
        if (!ScalarScope::active) throw InvalidInputException("DuckDB scalar outside its scan");
        auto &scope = *ScalarScope::active;
        scope.context.InterruptCheck();
        auto &input = *reinterpret_cast<DataChunk *>(chunk);
        auto &output = *reinterpret_cast<Vector *>(target);
        string key(reinterpret_cast<const char *>(bytes), len);
        // A projected result can borrow executor scratch until the whole
        // chunk is consumed. Distinct output slots need distinct scratch.
        key.append(reinterpret_cast<const char *>(&slot), sizeof(slot));
        auto &call = scope.worker.calls[key];
        if (!call.executor) {
            MemoryStream stream(const_cast<uint8_t *>(bytes), len);
            bound_parameter_map_t parameters;
            auto expr = BinaryDeserializer::Deserialize<Expression>(stream, scope.context, parameters);
            CheckInputs(*expr, input);
            if (!expr->IsConsistent() || expr->IsVolatile() || expr->HasParameter()) {
                throw InvalidInputException("DuckDB scalar binding changed");
            }
            call.expression = std::move(expr);
            call.executor = make_uniq<ExpressionExecutor>(scope.context, *call.expression);
        }
        if (call.expression->GetReturnType() != output.GetType() || call.expression->CanThrow() != can_throw ||
            call.expression->PropagatesNullValues() != strict) {
            throw InvalidInputException("DuckDB scalar signature changed");
        }
        try {
            call.executor->ExecuteExpression(input, output);
            if (!slot) output.Flatten();
        } catch (const std::exception &ex) {
            // The scan can retry a failed guarded expression on a subset.
            scope.worker.calls.erase(key);
            throw std::runtime_error(ErrorData(ex).Message());
        }
    });
}
