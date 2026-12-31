// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "duckdb/execution/expression_executor.hpp"

namespace duckdb {

// DuckDB can resume a parked task on another thread. Only the borrow is
// thread-local. The task owns the executor, its scratch space and its tree.
struct ScalarWorker {
    struct Call {
        bool can_throw = false;
        bool strict = false;
        unique_ptr<Expression> expression;
        unique_ptr<ExpressionExecutor> executor;
    };
    unordered_map<string, Call> calls;
};

struct ScalarScope {
    static thread_local ScalarScope *active;
    ScalarScope *previous = active;
    ClientContext &context;
    ScalarWorker &worker;

    ScalarScope(ClientContext &context, ScalarWorker &worker) : context(context), worker(worker) {
        active = this;
    }
    ScalarScope(const ScalarScope &) = delete;
    ~ScalarScope() {
        active = previous;
    }
};

} // namespace duckdb
