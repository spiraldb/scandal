// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

// Table-scan functions (`vortex_table_scan`, `scandal_vortex`, `scandal_parquet`, `scandal_duckdb`):
// one Scan v3 covers every file cooperatively, rather than DuckDB's multi-file reader handing over
// one file at a time. Each function carries an opaque Rust format. See src/table_scan/.

#include "data.hpp"
#include "error.hpp"
#include "multi_file_reader.hpp"
#include "table_function.hpp"
#include "expr.h"
#include "table_function.h"
#include "vortex.h"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/enums/file_glob_options.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace {

/// The Rust format a table-scan function reads, with the SQL name and file extension it globs.
struct TableScanInfo final : TableFunctionInfo {
    TableScanInfo(string name_p, string extension_p, const void *format_p)
        : name(std::move(name_p)), extension(std::move(extension_p)), format(format_p) {
    }

    string name;
    string extension;
    const void *format;
};

struct TableScanBindData final : TableFunctionData {
    explicit TableScanBindData(unique_ptr<CData> ffi_table_p) : ffi_table(std::move(ffi_table_p)) {
        ffi_bind = duckdb_table_scan_bind_state(ffi_table->DataPtr());
    }

    unique_ptr<FunctionData> Copy() const override {
        const duckdb_vx_data copy = duckdb_table_scan_bind_clone(ffi_table->DataPtr());
        return make_uniq<TableScanBindData>(unique_ptr<CData>(reinterpret_cast<CData *>(copy)));
    }

    bool Equals(const FunctionData &other) const override {
        return ffi_table.get() == other.Cast<TableScanBindData>().ffi_table.get();
    }

    /// The table's bind state: its files, and the scan bind state below.
    unique_ptr<CData> ffi_table;
    /// The scan bind state inside `ffi_table`, which the shared pushdowns take.
    void *ffi_bind = nullptr;
};

struct TableScanGlobalState final : GlobalTableFunctionState {
    idx_t MaxThreads() const override {
        return max_threads;
    }

    unique_ptr<CData> ffi_global;
    idx_t max_threads = 1;
};

struct TableScanLocalState final : LocalTableFunctionState {
    unique_ptr<CData> ffi_local;
};

void *GetFfiBind(const FunctionData *bind_data) {
    return bind_data->Cast<TableScanBindData>().ffi_bind;
}

unique_ptr<FunctionData> TableScanBind(ClientContext &context,
                                       TableFunctionBindInput &input,
                                       vector<LogicalType> &return_types,
                                       vector<Identifier> &names) {
    const TableScanInfo &info = input.info->Cast<TableScanInfo>();
    auto multi_file_reader = MultiFileReader::CreateDefault(info.name);
    auto file_list =
        multi_file_reader->CreateFileList(context,
                                          input.inputs[0],
                                          FileGlobInput(FileGlobOptions::DISALLOW_EMPTY, info.extension));
    const vector<OpenFileInfo> files = file_list->GetAllFiles();
    vector<const char *> paths;
    vector<size_t> path_lens;
    paths.reserve(files.size());
    path_lens.reserve(files.size());
    for (const OpenFileInfo &file : files) {
        paths.push_back(file.path.data());
        path_lens.push_back(file.path.size());
    }

    vector<string> arg_values;
    vector<const char *> args;
    vector<size_t> arg_lens;
    arg_values.reserve(input.inputs.size() - 1);
    for (idx_t idx = 1; idx < input.inputs.size(); idx++) {
        if (input.inputs[idx].IsNull()) {
            throw BinderException("%s: argument %llu must not be NULL", info.name, idx + 1);
        }
        arg_values.push_back(StringValue::Get(input.inputs[idx]));
    }
    for (const string &arg : arg_values) {
        args.push_back(arg.data());
        arg_lens.push_back(arg.size());
    }

    VortexBindResult result = {return_types, names};
    duckdb_vx_error error = nullptr;
    const duckdb_vx_data ffi_table = duckdb_table_scan_bind(info.format,
                                                            reinterpret_cast<duckdb_client_context>(&context),
                                                            paths.data(),
                                                            path_lens.data(),
                                                            paths.size(),
                                                            args.data(),
                                                            arg_lens.data(),
                                                            args.size(),
                                                            reinterpret_cast<duckdb_bind_result>(&result),
                                                            &error);
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    return make_uniq<TableScanBindData>(unique_ptr<CData>(reinterpret_cast<CData *>(ffi_table)));
}

unique_ptr<GlobalTableFunctionState> TableScanInitGlobal(ClientContext &context,
                                                         TableFunctionInitInput &input) {
    const TableScanBindData &bind = input.bind_data->Cast<TableScanBindData>();

    vector<idx_t> column_ids(input.column_ids.begin(), input.column_ids.end());
    const bool prunes_columns =
        !input.projection_ids.empty() && input.projection_ids.size() != column_ids.size();
    duckdb_vx_tfunc_init_input ffi_input = {
        .bind_data = bind.ffi_bind,
        .column_ids = column_ids.data(),
        .column_ids_count = column_ids.size(),
        .projection_ids = prunes_columns ? input.projection_ids.data() : nullptr,
        .projection_ids_count = prunes_columns ? input.projection_ids.size() : 0,
        .filters = reinterpret_cast<duckdb_vx_table_filter_set>(input.filters.get()),
        .client_context = reinterpret_cast<duckdb_client_context>(&context),
    };

    duckdb_vx_error error = nullptr;
    const duckdb_vx_data ffi_global =
        duckdb_table_scan_init_global(bind.ffi_table->DataPtr(), &ffi_input, &error);
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    auto result = make_uniq<TableScanGlobalState>();
    result->ffi_global = unique_ptr<CData>(reinterpret_cast<CData *>(ffi_global));
    result->max_threads = duckdb_table_scan_max_threads(result->ffi_global->DataPtr());
    return result;
}

unique_ptr<LocalTableFunctionState> TableScanInitLocal(ExecutionContext &,
                                                       TableFunctionInitInput &,
                                                       GlobalTableFunctionState *global_state) {
    const TableScanGlobalState &global = global_state->Cast<TableScanGlobalState>();
    const duckdb_vx_data ffi_local = duckdb_table_scan_init_local(global.ffi_global->DataPtr());
    auto result = make_uniq<TableScanLocalState>();
    result->ffi_local = unique_ptr<CData>(reinterpret_cast<CData *>(ffi_local));
    return result;
}

void TableScanFunction(ClientContext &, TableFunctionInput &input, DataChunk &output) {
    const TableScanGlobalState &global = input.global_state->Cast<TableScanGlobalState>();
    TableScanLocalState &local = input.local_state->Cast<TableScanLocalState>();
    // A synchronous scan must not return BLOCKED without tasks, so it waits on its thread.
    const bool can_park = input.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR &&
                          input.interrupt_state && input.interrupt_state->CanCallback();
    const InterruptState *parkable_task = can_park ? input.interrupt_state.get() : nullptr;

    while (true) {
        duckdb_vx_error error = nullptr;
        vector<unique_ptr<AsyncTask>> tasks;
        const duckdb_vx_scan_status status = duckdb_table_scan_scan(
            global.ffi_global->DataPtr(),
            local.ffi_local->DataPtr(),
            reinterpret_cast<duckdb_data_chunk>(&output),
            reinterpret_cast<duckdb_vx_async_tasks>(&tasks),
            reinterpret_cast<duckdb_vx_interrupt>(const_cast<InterruptState *>(parkable_task)),
            &error);
        if (error) {
            throw InvalidInputException(IntoErrString(error));
        }
        switch (status) {
        case DUCKDB_VX_SCAN_FINISHED:
            input.async_result = SourceResultType::FINISHED;
            return;
        case DUCKDB_VX_SCAN_HAVE_MORE_OUTPUT:
            if (output.size() > 0) {
                input.async_result = SourceResultType::HAVE_MORE_OUTPUT;
                return;
            }
            break;
        case DUCKDB_VX_SCAN_BLOCKED_ON_READS: {
            AsyncResult blocked(std::move(tasks), TaskSchedulerType::ASYNC);
            if (input.HandleBlocked(blocked)) {
                return;
            }
            break;
        }
        case DUCKDB_VX_SCAN_PARKED: {
            AsyncResult parked;
            parked = AsyncResultType::BLOCKED;
            if (input.HandleBlocked(parked)) {
                return;
            }
            break;
        }
        default:
            throw InternalException("unknown Vortex scan status");
        }
    }
}

void TableScanPushdownComplexFilter(ClientContext &,
                                    LogicalGet &,
                                    FunctionData *bind_data,
                                    vector<unique_ptr<Expression>> &filters) {
    void *const ffi_bind = GetFfiBind(bind_data);
    duckdb_vx_error error = nullptr;
    for (auto iter = filters.begin(); iter != filters.end();) {
        const bool pushed =
            duckdb_table_function_pushdown_complex_filter(ffi_bind,
                                                          reinterpret_cast<duckdb_vx_expr>(iter->get()),
                                                          &error);
        if (error) {
            throw BinderException(IntoErrString(error));
        }
        iter = pushed ? filters.erase(iter) : std::next(iter);
    }
}

unique_ptr<NodeStatistics> TableScanCardinality(ClientContext &, const FunctionData *bind_data) {
    const TableScanBindData &bind = bind_data->Cast<TableScanBindData>();
    duckdb_vx_node_statistics stats = {};
    duckdb_table_function_cardinality(bind.ffi_bind,
                                      duckdb_table_scan_file_count(bind.ffi_table->DataPtr()),
                                      &stats);
    auto out = make_uniq<NodeStatistics>();
    out->has_estimated_cardinality = stats.has_estimated_cardinality;
    out->estimated_cardinality = stats.estimated_cardinality;
    out->has_max_cardinality = stats.has_max_cardinality;
    out->max_cardinality = stats.max_cardinality;
    return out;
}

double
TableScanProgress(ClientContext &, const FunctionData *, const GlobalTableFunctionState *global_state) {
    const TableScanGlobalState &global = global_state->Cast<TableScanGlobalState>();
    return duckdb_table_scan_progress(global.ffi_global->DataPtr());
}

InsertionOrderPreservingMap<string> TableScanToString(TableFunctionToStringInput &input) {
    InsertionOrderPreservingMap<string> result;
    duckdb_table_function_to_string(GetFfiBind(input.bind_data.get()),
                                    reinterpret_cast<duckdb_vx_string_map>(&result));
    result["Function"] = input.table_function.function_info->Cast<TableScanInfo>().name;
    return result;
}

virtual_column_map_t TableScanVirtualColumns(ClientContext &, optional_ptr<FunctionData>) {
    virtual_column_map_t result;
    result.insert({COLUMN_IDENTIFIER_EMPTY, TableColumn(Identifier(""), LogicalType::BOOLEAN)});
    return result;
}

duckdb_state register_table_scan(DatabaseInstance &db,
                                 const string &name,
                                 const string &extension,
                                 const void *format,
                                 idx_t extra_args,
                                 LogicalType path_type) {
    vector<LogicalType> arguments {std::move(path_type)};
    for (idx_t idx = 0; idx < extra_args; idx++) {
        arguments.emplace_back(LogicalType::VARCHAR);
    }
    TableFunction fn(Identifier(name), std::move(arguments), TableScanFunction, TableScanBind);
    fn.function_info = make_shared_ptr<TableScanInfo>(name, extension, format);
    fn.init_global = TableScanInitGlobal;
    fn.init_local = TableScanInitLocal;
    fn.projection_pushdown = true;
    fn.filter_pushdown = true;
    fn.filter_prune = true;
    fn.pushdown_expression = [](auto &, const auto &, Expression &expression) {
        return duckdb_table_function_pushdown_expression(reinterpret_cast<duckdb_vx_expr>(&expression));
    };
    fn.pushdown_complex_filter = TableScanPushdownComplexFilter;
    fn.cardinality = TableScanCardinality;
    fn.table_scan_progress = TableScanProgress;
    fn.to_string = TableScanToString;
    fn.get_virtual_columns = TableScanVirtualColumns;

    try {
        auto &system_catalog = Catalog::GetSystemCatalog(db);
        auto data = CatalogTransaction::GetSystemTransaction(db);
        CreateTableFunctionInfo tf_info(fn);
        tf_info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
        system_catalog.CreateFunction(data, tf_info);
    } catch (const std::exception &e) {
        ErrorData data(e);
        DUCKDB_LOG_ERROR(db, "Failed to create the " + name + " function:\t" + data.Message());
        return DuckDBError;
    }
    return DuckDBSuccess;
}

} // namespace

bool is_table_scan(const BoundTableFunction &function) {
    return function.function == TableScanFunction;
}

bool table_scan_aggregate_pushdown(ClientContext &, const TableFunctionUngroupedAggregateInput &input) {
    if (input.get.table_filters.HasMultiColumnFilters()) {
        return false;
    }
    void *const ffi_bind = GetFfiBind(input.get.bind_data.get());
    duckdb_vx_error error_out = nullptr;
    const auto ffi_input =
        reinterpret_cast<duckdb_vx_agg_input>(const_cast<TableFunctionUngroupedAggregateInput *>(&input));
    const bool res = duckdb_table_function_pushdown_projection_aggregates(ffi_bind, ffi_input, &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }
    return res;
}

extern "C" duckdb_state duckdb_vx_register_table_scan(duckdb_database ffi_db,
                                                      const char *name,
                                                      const char *extension,
                                                      const void *format,
                                                      idx_t extra_args) {
    D_ASSERT(ffi_db && name && extension && format);
    const DatabaseWrapper &wrapper = *reinterpret_cast<DatabaseWrapper *>(ffi_db);
    DatabaseInstance &db = *wrapper.database->instance;
    for (LogicalType type : {LogicalType(LogicalType::VARCHAR), LogicalType::LIST(LogicalType::VARCHAR)}) {
        if (register_table_scan(db, name, extension, format, extra_args, type) == DuckDBError) {
            return DuckDBError;
        }
    }
    return DuckDBSuccess;
}
