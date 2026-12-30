// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include <algorithm>
#include <atomic>
#include <mutex>
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/binder.hpp"

#include "data.hpp"
#include "error.hpp"
#include "scan_state.hpp"
#include "expr.h"
#include "join_filter.hpp"
#include "scalar.hpp"
#include "table_function.h"
#include "adapter.h"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/enums/file_glob_options.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"
#include "duckdb/storage/statistics/struct_stats.hpp"
#include "duckdb/function/partition_stats.hpp"

// In a scan-owned copy the column is relative to the stored schema. Removing
// the table binding distinguishes it from a slot in a DuckDB logical plan.
bool bind_scan_column(const LogicalGet &get, BoundColumnRefExpression &column, bool allow_struct, bool allow_position) {
    auto &binding = column.BindingMutable();
    const auto &ids = get.GetColumnIds();
    if (column.Depth() || binding.table_index != get.table_index || binding.column_index >= ids.size()) {
        return false;
    }
    const auto &id = ids[binding.column_index];
    if (!id.HasPrimaryIndex()) return false;
    const idx_t index = id.GetPrimaryIndex();
    if (IsVirtualColumn(index)) {
        if (!allow_position || index != MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) return false;
    } else if (index >= get.returned_types.size() ||
               (id.HasChildren() && (!allow_struct || column.GetReturnType().id() != LogicalTypeId::STRUCT ||
                                     column.GetReturnType() != get.returned_types[index]))) {
        return false;
    }
    binding = ColumnBinding(TableIndex(), ProjectionIndex(index));
    return true;
}

unique_ptr<Expression> scan_filter(const LogicalGet &get, const Expression &filter) {
    auto copy = filter.Copy();
    bool ok = true;
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(copy, [&](BoundColumnRefExpression &column, auto &) {
        ok = ok && bind_scan_column(get, column, true, true);
    });
    if (!ok) return nullptr;
    return copy;
}

namespace {

struct ScanStore final : ClientContextState {
    explicit ScanStore(duckdb_vx_data (*create)()) : data(reinterpret_cast<CData *>(create())) {
    }
    unique_ptr<CData> data;
};

// DuckDB's catalog and bound function copies share ownership of the Rust factory.
struct TableScanInfo final : TableFunctionInfo {
    TableScanInfo(string name_p, const char *extension_p, shared_ptr<CData> registration_p, idx_t extra_args_p)
        : name(std::move(name_p)), lists_files(extension_p != nullptr),
          extension(extension_p ? extension_p : ""), registration(std::move(registration_p)),
          extra_args(extra_args_p) {
    }

    string name;
    bool lists_files;
    string extension;
    shared_ptr<CData> registration;
    vector<pair<string, LogicalType>> required;
    vector<pair<string, LogicalType>> options;
    idx_t extra_args;
};

// Keep the physical schema from before any pushdowns (e.g. unnest changes the output type).
struct TableScanSource {
    vector<string> files;
    vector<string> args;
    vector<Value> constants;
    bool union_by_name = false;
    vector<LogicalType> types;
    vector<string> names;
    bool positioned = false;
    string position;
    idx_t key = DConstants::INVALID_INDEX;
};

struct TableScanBindData final : TableFunctionData {
    TableScanBindData(unique_ptr<CData> ffi_table_p, shared_ptr<const TableScanSource> source_p)
        : ffi_table(std::move(ffi_table_p)), source(std::move(source_p)) {
        ffi_bind = duckdb_table_scan_bind_state(ffi_table->DataPtr());
    }

    unique_ptr<FunctionData> Copy() const override {
        const duckdb_vx_data copy = duckdb_table_scan_bind_clone(ffi_table->DataPtr());
        auto result = make_uniq<TableScanBindData>(unique_ptr<CData>(reinterpret_cast<CData *>(copy)), source);
        result->output_limit = output_limit;
        return result;
    }

    bool Equals(const FunctionData &other) const override {
        return ffi_table.get() == other.Cast<TableScanBindData>().ffi_table.get();
    }

    /// The table's bind state: its files, and the scan bind state below.
    unique_ptr<CData> ffi_table;
    /// The scan bind state inside `ffi_table`, which the shared pushdowns take.
    void *ffi_bind = nullptr;
    shared_ptr<const TableScanSource> source;
    idx_t output_limit = DConstants::INVALID_INDEX;
};

struct TableScanGlobalState final : GlobalTableFunctionState {
    vector<column_t> partition_keys;
    vector<JoinFilter> filters;
    idx_t MaxThreads() const override {
        return max_threads;
    }

    std::once_flag open;
    std::atomic<bool> ready {false};
    unique_ptr<CData> ffi_global;
    idx_t max_threads = 1;
};

struct RevisionState final : GlobalTableFunctionState {
    bool finished = false;
};

struct TableScanLocalState final : LocalTableFunctionState {
    ScalarWorker expressions;
    unique_ptr<CData> ffi_local;
};

struct TakeGlobal final : GlobalTableFunctionState {
    unique_ptr<CData> shared;
    std::atomic<uint64_t> next {0};
};

struct TakeState final : LocalTableFunctionState {
    unique_ptr<DataChunk> pending;
    vector<idx_t> outputs;
    vector<idx_t> fields;
    vector<LogicalType> payload_types;
    uint64_t announcement = 0;
};

void *GetFfiBind(const FunctionData *bind_data) {
    return bind_data->Cast<TableScanBindData>().ffi_bind;
}

unique_ptr<TableScanBindData> BindSource(ClientContext &context,
                                        const TableScanInfo &info,
                                        vector<string> files,
                                        vector<string> arg_values,
                                        vector<LogicalType> &return_types,
                                        vector<Identifier> &names,
                                        optional_ptr<Binder> binder = nullptr, vector<Value> constants = {}, bool union_by_name = false, string position = "", idx_t key = DConstants::INVALID_INDEX, bool revision = false) {
    vector<const char *> paths;
    vector<size_t> path_lens;
    paths.reserve(files.size());
    path_lens.reserve(files.size());
    for (const string &file : files) {
        paths.push_back(file.data());
        path_lens.push_back(file.size());
    }

    vector<const char *> args;
    vector<size_t> arg_lens;
    for (const string &arg : arg_values) {
        args.push_back(arg.data());
        arg_lens.push_back(arg.size());
    }

    VortexBindResult result = {return_types, names, &constants, union_by_name};
    duckdb_vx_error error = nullptr;
    const duckdb_vx_data ffi_table = duckdb_table_scan_bind(info.registration->DataPtr(),
                                                            reinterpret_cast<duckdb_client_context>(&context),
                                                            paths.data(),
                                                            path_lens.data(),
                                                            paths.size(),
                                                            args.data(),
                                                            arg_lens.data(),
                                                            args.size(),
                                                            binder != nullptr,
                                                            revision || !position.empty(),
                                                            reinterpret_cast<duckdb_bind_result>(&result),
                                                            &error);
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    unique_ptr<CData> table(reinterpret_cast<CData *>(ffi_table));
    // DuckDB may eliminate a join using these bounds. A prepared plan cannot
    // carry the proof across file replacements, even if no scan survives.
    if (binder) {
        binder->SetAlwaysRequireRebind();
    }
    auto source = make_shared_ptr<TableScanSource>();
    source->positioned = binder && std::none_of(names.begin(), names.end(), [](const Identifier &name) {
        return name.GetIdentifierName() == "file_row_number";
    });
    if (!position.empty() && key == DConstants::INVALID_INDEX) {
        for (auto &name : names) {
            if (name == Identifier(position)) {
                throw BinderException("Position column %s already exists", position);
            }
        }
        source->positioned = true;
        source->position = std::move(position);
    }
    source->key = key;
    source->files = std::move(files);
    source->union_by_name = union_by_name;
    source->constants = std::move(constants);
    source->args = std::move(arg_values);
    source->types = return_types;
    source->names = IdentifiersToStrings(names);
    return make_uniq<TableScanBindData>(std::move(table), std::move(source));
}

string PositionRevision(ClientContext &context, const TableScanBindData &bind) {
    string result;
    duckdb_vx_error error = nullptr;
    duckdb_position_revision(reinterpret_cast<duckdb_client_context>(&context), bind.ffi_table->DataPtr(),
                             &result, [](void *out, const uint8_t *bytes, size_t len) {
                                 static_cast<string *>(out)->assign(reinterpret_cast<const char *>(bytes), len);
                             }, &error);
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    return result;
}

void Revision(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
    auto &state = input.global_state->Cast<RevisionState>();
    if (!state.finished) {
        output.data[0].Append(Value(PositionRevision(context, input.bind_data->Cast<TableScanBindData>())));
        output.SetCardinalityUnsafe(1);
        state.finished = true;
    }
}

unique_ptr<FunctionData> TableScanBind(ClientContext &context,
                                       TableFunctionBindInput &input,
                                       vector<LogicalType> &return_types,
                                       vector<Identifier> &names) {
    const TableScanInfo &info = input.info->Cast<TableScanInfo>();
    vector<string> files;
    vector<Value> constants;
    bool union_by_name = false;
    vector<string> arg_values;
    string position;
    auto option = input.named_parameters.find(Identifier("position"));
    if (option != input.named_parameters.end()) {
        if (option->second.IsNull() || (position = StringValue::Get(option->second)).empty()) {
            throw BinderException("Expected a position column name");
        }
        input.named_parameters.erase(option);
    }
    auto rev = input.named_parameters.find(Identifier("revision"));
    string expected;
    if (rev != input.named_parameters.end()) {
        if (position.empty() || rev->second.IsNull() || (expected = StringValue::Get(rev->second)).empty()) {
            throw BinderException("revision requires a position name and a saved revision");
        }
        input.named_parameters.erase(rev);
    }
    const idx_t args = !input.input_table_types.empty() ? 1 + info.extra_args : input.inputs.size();
    for (idx_t idx = 1; idx < args; idx++) {
        if (input.inputs.at(idx).IsNull()) {
            throw BinderException("%s: %s must not be NULL", info.name, info.required.at(idx - 1).first);
        }
        arg_values.push_back(input.inputs[idx].ToString());
    }
    // Encode named arguments in declaration order for stable replay and object keys.
    for (const auto &entry : info.options) {
        auto value = input.named_parameters.find(Identifier(entry.first));
        if (value != input.named_parameters.end()) {
            if (value->second.IsNull()) {
                throw BinderException("%s: %s must not be NULL", info.name, entry.first);
            }
            arg_values.push_back(entry.first);
            arg_values.push_back(value->second.ToString());
            input.named_parameters.erase(value);
        }
    }
    if (!info.lists_files) {
        if (input.inputs.at(0).IsNull()) {
            throw BinderException("%s: path must not be NULL", info.name);
        }
        files.push_back(StringValue::Get(input.inputs.at(0)));
        // Replay stores the root verbatim. Keep userinfo and signed URLs out of it.
        const auto &root = files.back();
        if (root.find("://") != string::npos && root.find_first_of("@?#") != string::npos) {
            input.table_function.verify_serialization = false;
            input.table_function.serialize = nullptr;
            input.table_function.deserialize = nullptr;
        }
    } else {
        auto reader = MultiFileReader::CreateDefault(info.name);
        MultiFileOptions options;
        for (auto &kv : input.named_parameters) {
            reader->ParseOption(kv.first, kv.second, options, context);
        }
        FileGlobInput glob(FileGlobOptions::DISALLOW_EMPTY, info.extension);
        glob.allow_empty = options.allow_empty;
        union_by_name = options.union_by_name;
        auto list = reader->CreateFileList(context, input.inputs.at(0), glob);
        for (const auto &file : list->GetAllFiles()) {
            files.push_back(file.path);
        }
        if (!files.empty()) {
            options.AutoDetectHivePartitioning(*list, context);
            if (options.filename) {
                constants.emplace_back(options.filename_column);
                for (const auto &path : files) {
                    constants.emplace_back(path);
                }
            }
            if (options.hive_partitioning) {
                const auto keys = HivePartitioning::Parse(files.front());
                for (const auto &key : keys) {
                    constants.emplace_back(key.first);
                    for (const auto &path : files) {
                        const auto values = HivePartitioning::Parse(path);
                        if (values.size() != keys.size() || !values.count(key.first)) {
                            throw BinderException("Hive partition mismatch in %s", path);
                        }
                        constants.push_back(options.GetHivePartitionValue(values.at(key.first), key.first, context));
                    }
                }
            }
        }
    }
    bool take = !input.input_table_types.empty();
    idx_t key = DConstants::INVALID_INDEX;
    if (take) {
        for (idx_t i = 0; i < input.input_table_types.size(); ++i) {
            if (input.input_table_names[i] == Identifier(position) && input.input_table_types[i] == LogicalType::UBIGINT) {
                key = i;
                break;
            }
        }
        if (position.empty() || key == DConstants::INVALID_INDEX) {
            throw BinderException("position must name a UBIGINT input column");
        }
    }
    const bool revision = input.table_function.function == Revision;
    auto bind = BindSource(context, info, std::move(files), std::move(arg_values), return_types, names, input.binder,
                           std::move(constants), union_by_name, position, key, revision);
    if (revision) {
        names = {Identifier("revision")};
        return_types = {LogicalType::VARCHAR};
        return bind;
    }
    if (!expected.empty() && expected != PositionRevision(context, *bind)) {
        throw BinderException("Stale position revision");
    }
    if (take) {
        names.insert(names.end(), input.input_table_names.begin(), input.input_table_names.end());
        QueryResult::DeduplicateColumns(names);
        return_types.insert(return_types.end(), input.input_table_types.begin(), input.input_table_types.end());
        return bind;
    }
    // Only a single snapshot with exact physical positions has a stable
    // identity shared by the key scan and DuckDB's deferred payload fetch.
    if (bind->source->positioned) {
        auto &fn = input.table_function;
        if (!position.empty()) {
            // Only our complex-filter hook knows the meaning of the virtual
            // address. Leave other operations on it with DuckDB.
            fn.filter_pushdown = false;
            fn.serialize = nullptr;
            fn.deserialize = nullptr;
        }
        fn.late_materialization = true;
        fn.get_row_id_columns = [](auto &, auto) -> vector<column_t> {
            return {MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER};
        };
    }
    return bind;
}

// DuckDB identifies common subplans by serialization. The arguments alone lose complex
// predicates removed from DuckDB's plan and can merge scans with different filters.
void TableScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> data,
                        const BoundTableFunction &) {
    if (!dynamic_cast<BinarySerializer *>(&serializer)) {
        throw SerializationException("ScanDAL table scan needs a binary serializer");
    }
    const auto &bind = data->Cast<TableScanBindData>();
    serializer.WriteProperty(100, "files", bind.source->files);
    serializer.WriteProperty(101, "args", bind.source->args);
    serializer.WriteProperty(102, "types", bind.source->types);
    serializer.WriteProperty(103, "names", bind.source->names);
    serialize_scan_state(serializer, bind.ffi_bind);
    serializer.WriteProperty(106, "constants", bind.source->constants);
    serializer.WriteProperty(107, "union_by_name", bind.source->union_by_name);
    serializer.WriteProperty(108, "output_limit", bind.output_limit + 1);
}

unique_ptr<FunctionData> TableScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
    if (!dynamic_cast<BinaryDeserializer *>(&deserializer)) {
        throw SerializationException("ScanDAL table scan needs a binary deserializer");
    }
    auto &context = deserializer.Get<ClientContext &>();
    const auto &info = function.function_info->Cast<TableScanInfo>();
    auto files = deserializer.ReadProperty<vector<string>>(100, "files");
    auto args = deserializer.ReadProperty<vector<string>>(101, "args");
    auto expected_types = deserializer.ReadProperty<vector<LogicalType>>(102, "types");
    auto expected_names = deserializer.ReadProperty<vector<string>>(103, "names");
    auto state = deserializer.ReadProperty<string>(104, "vortex_state");
    // Older plans recorded a per-aggregate ordering override.
    (void)deserializer.ReadPropertyWithDefault<bool>(105, "no_order");
    vector<LogicalType> types;
    vector<Identifier> names;
    auto constants = deserializer.ReadPropertyWithDefault<vector<Value>>(106, "constants");
    bool union_by_name = deserializer.ReadPropertyWithDefault<bool>(107, "union_by_name");
    auto bind = BindSource(context, info, std::move(files), std::move(args), types, names, nullptr, std::move(constants), union_by_name);
    if (bind->source->types != expected_types || bind->source->names != expected_names) {
        throw SerializationException("ScanDAL table schema changed since the scan was bound");
    }
    bind->output_limit = deserializer.ReadPropertyWithDefault<idx_t>(108, "output_limit") - 1;
    // Recover projected and unnested types from the expressions and physical schema.
    vector<LogicalType> projected_types;
    deserialize_scan_state(bind->ffi_bind, state, projected_types);
    return bind;
}

// Preorder pairs of field ordinal and child count. A leaf asks for the whole value.
static void AppendProjection(const ColumnIndex &column, const LogicalType &type, vector<idx_t> &out) {
    out.push_back(column.GetPrimaryIndex());
    if (type.id() != LogicalTypeId::STRUCT) {
        out.push_back(0);
        return;
    }
    out.push_back(column.ChildIndexCount());
    for (const auto &child : column.GetChildIndexes()) {
        AppendProjection(child, StructType::GetChildType(type, child.GetPrimaryIndex()), out);
    }
}

unique_ptr<GlobalTableFunctionState> TableScanInitGlobal(ClientContext &context,
                                                         TableFunctionInitInput &) {
    auto result = make_uniq<TableScanGlobalState>();
    result->max_threads = TaskScheduler::GetScheduler(context).NumberOfThreads();
    return result;
}

// The pipeline first becomes available when a local worker attaches. Open
// once with the sink's order requirement before handing out worker seats.
void OpenScan(ExecutionContext &execution, TableFunctionInitInput &input, TableScanGlobalState &global) {
    auto &context = execution.client;
    auto pipeline = execution.pipeline;
    auto sink = pipeline ? pipeline->GetSink() : optional_ptr<PhysicalOperator>();
    const bool ordered = !pipeline || pipeline->IsOrderDependent() ||
                         (sink && sink->RequiredPartitionInfo().RequiresBatchIndex());
    const TableScanBindData &bind = input.bind_data->Cast<TableScanBindData>();

    if (sink) {
        const auto required = sink->RequiredPartitionInfo();
        for (auto slot : required.partition_columns) {
            auto index = input.projection_ids.empty() ? slot : input.projection_ids.at(slot);
            global.partition_keys.push_back(input.column_ids.at(index));
        }
    }
    vector<idx_t> column_ids(input.column_ids.begin(), input.column_ids.end());
    vector<idx_t> extracts;
    if (duckdb_vx_scan_rows(bind.ffi_bind)) {
        for (const auto &column : input.column_indexes) {
            if (column.HasChildren() && !column.IsVirtualColumn()) {
                AppendProjection(column, bind.source->types.at(column.GetPrimaryIndex()), extracts);
            }
        }
    }
    duckdb_vx_tfunc_init_input ffi_input = {
        .bind_data = bind.ffi_bind,
        .column_ids = column_ids.data(),
        .column_ids_count = column_ids.size(),
        .projection_ids = input.projection_ids.data(),
        .projection_ids_count = input.projection_ids.size(),
        .filters = reinterpret_cast<duckdb_vx_table_filter_set>(input.filters.get()),
        .client_context = reinterpret_cast<duckdb_client_context>(&context),
        .max_threads = static_cast<size_t>(TaskScheduler::GetScheduler(context).NumberOfThreads()),
        .extracts = extracts.data(),
        .extracts_len = extracts.size(),
    };

    duckdb_vx_error error = nullptr;
    duckdb_vx_data ffi_global;
    {
        JoinScope scope(global.filters, &global.filters);
        ffi_global = duckdb_table_scan_init_global(
            bind.ffi_table->DataPtr(), &ffi_input, bind.output_limit, ordered, &error);
    }
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    global.ffi_global = unique_ptr<CData>(reinterpret_cast<CData *>(ffi_global));
    global.ready.store(true);
}

unique_ptr<LocalTableFunctionState> TableScanInitLocal(ExecutionContext &context,
                                                       TableFunctionInitInput &input,
                                                       GlobalTableFunctionState *global_state) {
    auto &global = global_state->Cast<TableScanGlobalState>();
    auto result = make_uniq<TableScanLocalState>();
    ScalarScope scalars(context.client, result->expressions);
    std::call_once(global.open, [&] { OpenScan(context, input, global); });
    duckdb_vx_error error = nullptr;
    const duckdb_vx_data ffi_local = duckdb_table_scan_init_local(global.ffi_global->DataPtr(), &error);
    if (error) {
        throw InvalidInputException(IntoErrString(error));
    }
    result->ffi_local = unique_ptr<CData>(reinterpret_cast<CData *>(ffi_local));
    return result;
}

void TableScanFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
    const TableScanGlobalState &global = input.global_state->Cast<TableScanGlobalState>();
    TableScanLocalState &local = input.local_state->Cast<TableScanLocalState>();
    // A synchronous scan must not return BLOCKED without tasks, so it waits on its thread.
    const bool can_park = input.results_execution_mode == AsyncResultsExecutionMode::TASK_EXECUTOR &&
                          input.interrupt_state && input.interrupt_state->CanCallback();
    const InterruptState *parkable_task = can_park ? input.interrupt_state.get() : nullptr;

    while (true) {
        duckdb_vx_error error = nullptr;
        duckdb_vx_scan_status status;
        {
            ScalarScope scalars(context, local.expressions);
            JoinScope scope(global.filters);
            status = duckdb_table_scan_scan(
                global.ffi_global->DataPtr(),
                local.ffi_local->DataPtr(),
                reinterpret_cast<duckdb_data_chunk>(&output),
                reinterpret_cast<duckdb_vx_interrupt>(const_cast<InterruptState *>(parkable_task)),
                &error);
        }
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
        case DUCKDB_VX_SCAN_PARKED: {
            AsyncResult parked;
            parked = AsyncResultType::BLOCKED;
            if (input.HandleBlocked(parked)) {
                return;
            }
            break;
        }
        default:
            throw InternalException("unknown ScanDAL scan status");
        }
    }
}

// Keep contradictions visible to DuckDB so it can eliminate the whole
// subtree. For other equalities the scan needs the predicate at bind time
// to estimate the surviving domain of *other* keys used in joins.
bool OutsideDomain(const LogicalGet &get, const TableScanBindData &bind, const Expression &expr) {
    if (expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
        return false;
    }
    const auto &cmp = expr.Cast<BoundFunctionExpression>();
    auto left = &BoundComparisonExpression::Left(cmp);
    auto right = &BoundComparisonExpression::Right(cmp);
    if (left->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
        std::swap(left, right);
    }
    if (left->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
        right->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
        !left->GetReturnType().IsIntegral() || left->GetReturnType() != right->GetReturnType()) {
        return false;
    }
    const auto &column = left->Cast<BoundColumnRefExpression>().Binding();
    const auto &ids = get.GetColumnIds();
    if (column.table_index != get.table_index || column.column_index >= ids.size() ||
        ids[column.column_index].HasChildren()) {
        return false;
    }
    const auto index = ids[column.column_index].GetPrimaryIndex();
    if (index >= bind.source->types.size() || bind.source->types[index] != left->GetReturnType()) {
        return false;
    }
    const auto facts = duckdb_table_scan_statistics(bind.ffi_table->DataPtr(), &index, 1, true);
    unique_ptr<Value> low(reinterpret_cast<Value *>(facts.low));
    unique_ptr<Value> high(reinterpret_cast<Value *>(facts.high));
    const auto &v = right->Cast<BoundConstantExpression>().GetValue();
    return low && !v.IsNull() && low->type() == v.type() && (v < *low || v > *high);
}

bool UsesPosition(const LogicalGet &get, const Expression &expr) {
    bool found = false;
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &col) {
        const auto &id = col.Binding();
        if (id.table_index == get.table_index && id.column_index < get.GetColumnIds().size() &&
            get.GetColumnIds()[id.column_index].GetPrimaryIndex() == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
            found = true;
        }
    });
    return found;
}

// DuckDB's join optimizer uses a visible IS NOT NULL before statistics
// propagation. Keep that proof visible only when the scan can report it,
// so statistics propagation can remove the redundant test.
bool ReportsNoNulls(const LogicalGet &get, const TableScanBindData &bind, const Expression &expr) {
    const auto type = expr.GetExpressionType();
    if (type != ExpressionType::OPERATOR_IS_NOT_NULL && type != ExpressionType::OPERATOR_IS_NULL) {
        return false;
    }
    const auto &child = expr.Cast<BoundOperatorExpression>().GetChildren().front();
    if (child->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
        return false;
    }
    const auto &col = child->Cast<BoundColumnRefExpression>().Binding();
    const auto &ids = get.GetColumnIds();
    if (col.table_index != get.table_index || col.column_index >= ids.size() || ids[col.column_index].HasChildren()) {
        return false;
    }
    const auto index = ids[col.column_index].GetPrimaryIndex();
    return index < bind.source->types.size() && duckdb_table_scan_statistics(bind.ffi_table->DataPtr(), &index, 1, false).no_nulls;
}

void TableScanPushdownComplexFilter(ClientContext &,
                                    LogicalGet &get,
                                    FunctionData *bind_data,
                                    vector<unique_ptr<Expression>> &filters) {
    const auto &bind = bind_data->Cast<TableScanBindData>();
    void *const ffi_bind = GetFfiBind(bind_data);
    duckdb_vx_error error = nullptr;
    // DuckDB can offer inferred conjuncts before their source predicates.
    // Only the finished filter plan establishes their evaluation order.
    const bool unordered = filters.size() > 1;
    for (auto iter = filters.begin(); iter != filters.end();) {
        if (unordered && (*iter)->CanThrow()) {
            ++iter;
            continue;
        }
        auto copy = scan_filter(get, **iter);
        if (!copy) {
            ++iter;
            continue;
        }
        if (!bind.source->position.empty() && UsesPosition(get, **iter)) {
            if (duckdb_position_expression(ffi_bind, reinterpret_cast<duckdb_vx_expr>(copy.get()))) {
                iter = filters.erase(iter);
            } else {
                ++iter;
            }
            continue;
        }
        if (OutsideDomain(get, bind, **iter) || ReportsNoNulls(get, bind, **iter)) {
            ++iter;
            continue;
        }
        const bool pushed =
            duckdb_table_function_pushdown_complex_filter(ffi_bind,
                                                          reinterpret_cast<duckdb_vx_expr>(copy.get()),
                                                          &error);
        if (error) {
            throw BinderException(IntoErrString(error));
        }
        // A residual blocks ScanDAL's limit and Top N. Once both filter
        // conversion paths decline it, let DuckDB fetch payloads by row ID.
        if (!pushed && bind.source->positioned && !get.function.late_materialization &&
            !duckdb_table_function_pushdown_expression(reinterpret_cast<duckdb_vx_expr>(copy.get()))) {
            get.function.late_materialization = true;
        }
        iter = pushed && !ReportsNoNulls(get, bind, **iter) ? filters.erase(iter) : std::next(iter);
    }
}

// Delegate projection pushdown to Rust so `try_from_projection_expression` is
// the single source of truth. Only guard against user-defined functions in
// non-default schemas shadowing built-in names.
bool TableScanPushdownProjectionExpression(ClientContext &,
                                           const TableFunctionProjectionExpressionInput &input) {
    if (input.expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
        const auto &definition = input.expr.Cast<BoundFunctionExpression>().Function().GetDefinition();
        if (!definition) {
            return false;
        }
        const auto &qualified = definition->GetQualifiedName();
        if ((!qualified.Catalog().empty() && qualified.Catalog() != SYSTEM_CATALOG) ||
            (!qualified.Schema().empty() && qualified.Schema() != DEFAULT_SCHEMA)) {
            return false;
        }
    }

    if (input.get.GetColumnIds()[input.column_index].HasChildren()) {
        return false;
    }
    const auto column = input.get.GetColumnIds()[input.column_index].GetPrimaryIndex();
    auto ffi_expr = reinterpret_cast<duckdb_vx_expr>(const_cast<Expression *>(&input.expr));
    duckdb_vx_error error = nullptr;
    const bool pushed = duckdb_table_function_pushdown_projection_expression(
        GetFfiBind(input.get.bind_data.get()), ffi_expr, column, &error);
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    return pushed;
}

static unique_ptr<BaseStatistics> FieldStatistics(const TableScanBindData &bind, const LogicalType &type,
                                                   vector<idx_t> &path) {
    auto facts = duckdb_table_scan_statistics(bind.ffi_table->DataPtr(), path.data(), path.size(), true);
    auto stats = BaseStatistics::CreateUnknown(type);
    bool known = facts.no_nulls || facts.distinct;
    if (type.id() == LogicalTypeId::STRUCT) {
        for (idx_t i = 0; i < StructType::GetChildCount(type); ++i) {
            path.push_back(i);
            auto child = FieldStatistics(bind, StructType::GetChildType(type, i), path);
            path.pop_back();
            if (child) {
                StructStats::SetChildStats(stats, i, std::move(child));
                known = true;
            }
        }
    }
    if (facts.low) {
        unique_ptr<Value> low(reinterpret_cast<Value *>(facts.low));
        unique_ptr<Value> high(reinterpret_cast<Value *>(facts.high));
        if (low->type() == type && high->type() == type) {
            known = true;
            if (type.id() == LogicalTypeId::VARCHAR) {
                if (*low == *high) {
                    stats = BaseStatistics::FromConstant(*low);
                    if (!facts.no_nulls) stats.SetHasNull();
                } else {
                    StringStats::SetMin(stats, StringValue::Get(*low), StringStatsType::TRUNCATED_STATS);
                    StringStats::SetMax(stats, StringValue::Get(*high), StringStatsType::TRUNCATED_STATS);
                }
            } else {
                NumericStats::SetMin(stats, *low);
                NumericStats::SetMax(stats, *high);
            }
        }
    }
    if (facts.no_nulls) stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
    if (facts.distinct) stats.SetDistinctCount(facts.distinct);
    return known ? stats.ToUnique() : nullptr;
}

unique_ptr<BaseStatistics> TableScanStatistics(ClientContext &, TableFunctionGetStatisticsInput &input) {
    const auto &bind = input.bind_data->Cast<TableScanBindData>();
    const auto &index = input.column_index;
    if (!index.HasPrimaryIndex() || index.IsPushdownExtract()) return nullptr;
    auto column = index.GetPrimaryIndex();
    if (column >= bind.source->types.size()) return nullptr;
    vector<idx_t> path {column};
    return FieldStatistics(bind, bind.source->types[column], path);
}

unique_ptr<NodeStatistics> TableScanCardinality(ClientContext &, const FunctionData *bind_data) {
    const TableScanBindData &bind = bind_data->Cast<TableScanBindData>();
    duckdb_vx_node_statistics stats = {};
    duckdb_table_scan_cardinality(bind.ffi_table->DataPtr(), &stats);
    auto out = make_uniq<NodeStatistics>();
    out->has_estimated_cardinality = stats.has_estimated_cardinality;
    out->estimated_cardinality = stats.estimated_cardinality;
    out->has_max_cardinality = stats.has_max_cardinality;
    out->max_cardinality = stats.max_cardinality;
    return out;
}

double TableScanProgress(ClientContext &, const FunctionData *, const GlobalTableFunctionState *state) {
    if (!state) {
        return 0;
    }
    const auto &global = state->Cast<TableScanGlobalState>();
    if (!global.ready.load()) return 0;
    return duckdb_table_scan_progress(global.ffi_global->DataPtr());
}

void TableScanMetrics(TableFunctionGetMetricsInput &input) {
    if (!input.global_state) {
        return;
    }
    const auto &global = input.global_state->Cast<TableScanGlobalState>();
    InsertionOrderPreservingMap<string> result;
    if (!global.ready.load()) return;
    duckdb_table_scan_metrics(global.ffi_global->DataPtr(), reinterpret_cast<duckdb_vx_string_map>(&result));
    for (const auto &entry : result) {
        input.operator_metrics.AddExtraInfo(entry.first, entry.second);
    }
}

InsertionOrderPreservingMap<string> TableScanToString(TableFunctionToStringInput &input) {
    InsertionOrderPreservingMap<string> result;
    duckdb_table_function_to_string(GetFfiBind(input.bind_data.get()),
                                    reinterpret_cast<duckdb_vx_string_map>(&result));
    result["Function"] = input.table_function.function_info->Cast<TableScanInfo>().name;
    const auto &bind = input.bind_data->Cast<TableScanBindData>();
    result["files"] = std::to_string(duckdb_table_scan_files(bind.ffi_table->DataPtr()));
    const auto limit = bind.output_limit;
    if (limit != DConstants::INVALID_INDEX) {
        result["Scan Limit"] = std::to_string(limit);
    }
    return result;
}

virtual_column_map_t TableScanVirtualColumns(ClientContext &, optional_ptr<FunctionData> data) {
    virtual_column_map_t result;
    result.insert({COLUMN_IDENTIFIER_EMPTY, TableColumn(Identifier(""), LogicalType::BOOLEAN)});
    if (data && data->Cast<TableScanBindData>().source->positioned) {
        result.insert({MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
                       TableColumn(Identifier(data->Cast<TableScanBindData>().source->position), LogicalType::UBIGINT)});
    }
    return result;
}

// A pipeline worker owns one copied input and its ticket. DuckDB may
// recycle the input as soon as NEED_MORE_INPUT is returned.
unique_ptr<LocalTableFunctionState> TakeLocal(ExecutionContext &, TableFunctionInitInput &input, GlobalTableFunctionState *) {
    auto local = make_uniq<TakeState>();
    auto &types = input.bind_data->Cast<TableScanBindData>().source->types;
    for (auto id : input.column_ids) {
        local->outputs.push_back(id);
        if (id < types.size()) {
            local->fields.push_back(id);
            local->payload_types.push_back(types[id]);
        }
    }
    return local;
}

void Deliver(ExecutionContext &ctx, TableFunctionInput &data, const vector<uint64_t> &ids, DataChunk &output, DataChunk *current = nullptr) {
    auto &bind = data.bind_data->Cast<TableScanBindData>();
    auto &local = data.local_state->Cast<TakeState>();
    auto saved = std::move(local.pending);
    auto input = current ? current : saved.get();
    DataChunk payload;
    if (!local.fields.empty()) {
        payload.Initialize(ctx.client, local.payload_types);
    }
    auto &global = data.global_state->Cast<TakeGlobal>();
    const auto ticket = global.next.fetch_add(1);
    auto previous = input ? input->size() : 0;
    SelectionVector keep(previous);
    duckdb_vx_error error = nullptr;
    auto count = duckdb_table_take(bind.ffi_table->DataPtr(), reinterpret_cast<duckdb_client_context>(&ctx.client),
                      global.shared->DataPtr(), local.fields.data(), local.fields.size(), current ? ticket : local.announcement, ticket, ids.data(), ids.size(),
                      reinterpret_cast<duckdb_data_chunk>(&payload), keep.data(), previous, &error);
    if (error) {
        throw IOException(IntoErrString(error));
    }
    local.announcement = ticket;
    if (input && count) {
        idx_t field = 0;
        for (idx_t i = 0; i < local.outputs.size(); ++i) {
            auto id = local.outputs[i];
            if (id < bind.source->types.size()) {
                output.data.at(i).Reference(payload.data.at(field++));
            } else {
                output.data.at(i).Slice(input->data.at(id - bind.source->types.size()), keep, count);
            }
        }
    }
    output.SetCardinalityUnsafe(count);
}

OperatorResultType Take(ExecutionContext &ctx, TableFunctionInput &data, DataChunk &input, DataChunk &output) {
    if (!input.size()) {
        return OperatorResultType::NEED_MORE_INPUT;
    }
    auto &bind = data.bind_data->Cast<TableScanBindData>();
    UnifiedVectorFormat key;
    input.data[bind.source->key].ToUnifiedFormat(key);
    auto values = key.GetData<uint64_t>();
    vector<uint64_t> ids(input.size());
    for (idx_t i = 0; i < input.size(); i++) {
        auto j = key.sel->get_index(i);
        ids[i] = key.validity.RowIsValid(j) ? values[j] : UINT64_MAX;
    }
    // A batch-indexed sink associates output with the current source batch.
    // Do not carry an input across a change of batch index.
    auto sink = ctx.pipeline ? ctx.pipeline->GetSink() : optional_ptr<PhysicalOperator>();
    if (sink && sink->RequiredPartitionInfo().RequiresBatchIndex()) {
        Deliver(ctx, data, ids, output, &input);
        return OperatorResultType::NEED_MORE_INPUT;
    }
    Deliver(ctx, data, ids, output);
    auto &pending = data.local_state->Cast<TakeState>().pending;
    pending = make_uniq<DataChunk>();
    pending->Initialize(ctx.client, input.GetTypes());
    input.Copy(*pending);
    return OperatorResultType::NEED_MORE_INPUT;
}

void SetTakeCallbacks(TableFunction &fn) {
    fn.projection_pushdown = true;
    fn.init_global = [](ClientContext &ctx, TableFunctionInitInput &) -> unique_ptr<GlobalTableFunctionState> {
        auto global = make_uniq<TakeGlobal>();
        duckdb_vx_error error = nullptr;
        auto workers = TaskScheduler::GetScheduler(ctx).NumberOfThreads();
        global->shared.reset(reinterpret_cast<CData *>(duckdb_table_take_init(workers, &error)));
        if (error) throw IOException(IntoErrString(error));
        return global;
    };
    fn.init_local = TakeLocal;
    fn.in_out_function = Take;
    fn.in_out_function_final = [](ExecutionContext &ctx, TableFunctionInput &data, DataChunk &output) {
        if (data.local_state->Cast<TakeState>().pending) {
            Deliver(ctx, data, {}, output);
        }
        return OperatorFinalizeResultType::FINISHED;
    };
}

void ScanOptions(TableFunction &fn, const shared_ptr<TableScanInfo> &info, bool revision = false) {
    for (idx_t i = 0; i < info->required.size(); ++i) {
        auto &parameter = fn.GetSignature().GetParameter(i + 1);
        parameter.SetName(Identifier(info->required[i].first));
        parameter.SetType(info->required[i].second);
    }
    fn.GetSignature().WithTypedKwargs("options", [info, revision](TypedKwargs &options) {
        if (!revision) {
            options.Add("position", LogicalType::VARCHAR).Add("revision", LogicalType::VARCHAR);
        }
        for (const auto &entry : info->options) {
            options.Add(Identifier(entry.first), entry.second);
        }
        if (info->lists_files) {
            options.Add("filename", LogicalType::ANY).Add("hive_partitioning", LogicalType::BOOLEAN)
                .Add("allow_empty", LogicalType::BOOLEAN).Add("union_by_name", LogicalType::BOOLEAN);
        }
    });
}

// A name is followed by one typed value per file. The first value's
// offset is always positive. Each scan batch belongs to one file.
static idx_t FileConstant(const TableScanBindData &bind, column_t column) {
    const auto &source = *bind.source;
    if (source.constants.empty() || column >= source.names.size() ||
        !duckdb_vx_partition_key(bind.ffi_bind, column)) return 0;
    for (idx_t i = 0; i < source.constants.size(); i += source.files.size() + 1) {
        if (Identifier(source.names[column]) == Identifier(StringValue::Get(source.constants[i]))) {
            return i + 1;
        }
    }
    return 0;
}

TableFunction MakeTableScan(const shared_ptr<TableScanInfo> &info, idx_t extra_args,
                            vector<LogicalType> arguments, bool replayable) {
    for (idx_t idx = 0; idx < extra_args; idx++) {
        arguments.emplace_back(info->required.at(idx).second);
    }
    TableFunction fn(Identifier(info->name), std::move(arguments), TableScanFunction, TableScanBind);
    ScanOptions(fn, info);
    fn.function_info = info;
    fn.init_global = TableScanInitGlobal;
    fn.init_local = TableScanInitLocal;
    fn.order_preservation_type = OrderPreservationType::INSERTION_ORDER;
    fn.get_partition_info = [](ClientContext &, TableFunctionPartitionInput &input) {
        const auto &bind = input.bind_data->Cast<TableScanBindData>();
        for (auto column : input.partition_ids) {
            if (!FileConstant(bind, column)) return TablePartitionInfo::NOT_PARTITIONED;
        }
        return TablePartitionInfo::SINGLE_VALUE_PARTITIONS;
    };
    fn.get_partition_data = [](ClientContext &, TableFunctionGetPartitionInput &input) {
        auto &local = input.local_state->Cast<TableScanLocalState>();
        size_t file;
        OperatorPartitionData result(duckdb_table_scan_sequence(local.ffi_local->DataPtr(), &file));
        for (auto column : input.global_state->Cast<TableScanGlobalState>().partition_keys) {
            const auto &bind = input.bind_data->Cast<TableScanBindData>();
            auto offset = FileConstant(bind, column);
            if (!offset) throw InternalException("Missing file partition key %llu", column);
            result.partition_data.emplace_back(bind.source->constants.at(offset + file));
        }
        return result;
    };
    fn.projection_pushdown = true;
    fn.projection_expression_pushdown = TableScanPushdownProjectionExpression;
    fn.filter_pushdown = true;
    fn.filter_prune = true;
    fn.pushdown_expression = [](auto &, const auto &, Expression &expression) {
        return duckdb_table_function_pushdown_expression(reinterpret_cast<duckdb_vx_expr>(&expression));
    };
    fn.pushdown_complex_filter = TableScanPushdownComplexFilter;
    fn.cardinality = TableScanCardinality;
    fn.statistics_extended = TableScanStatistics;
    fn.to_string = TableScanToString;
    fn.get_metrics = TableScanMetrics;
    fn.table_scan_progress = TableScanProgress;
    if (replayable) {
        fn.serialize = TableScanSerialize;
        fn.deserialize = TableScanDeserialize;
    }
    fn.get_virtual_columns = TableScanVirtualColumns;

    return fn;
}

} // namespace

// Before filter pushdown both sides still expose their original bindings.
// Preserve the join layout so parent projection maps remain valid.
void plan_position_joins(Binder &binder, unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &node) {
    for (auto &child : node->children) plan_position_joins(binder, root, child);
    if (node->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) return;
    auto &join = node->Cast<LogicalComparisonJoin>();
    if (join.join_type != JoinType::INNER || join.conditions.size() != 1 || !join.expressions.empty()) return;
    auto &condition = join.conditions.front();
    if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
        condition.GetLHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
        condition.GetRHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
        condition.GetLHS().GetReturnType() != LogicalType::UBIGINT ||
        condition.GetRHS().GetReturnType() != LogicalType::UBIGINT) return;
    for (idx_t side = 0; side < 2; ++side) {
        if (join.children[side]->type != LogicalOperatorType::LOGICAL_GET) continue;
        auto &get = join.children[side]->Cast<LogicalGet>();
        if (!is_table_scan(get.function) || !get.bind_data || has_ordinality(get) ||
            get.extra_info.sample_options || get.table_filters.HasFilters() || get.has_pushed_projection ||
            !get.projection_ids.empty() || !get.children.empty() || get.dynamic_filters) continue;
        auto &bind = get.bind_data->Cast<TableScanBindData>();
        if (bind.source->position.empty()) continue;
        const auto &pos = (side ? condition.GetRHS() : condition.GetLHS()).Cast<BoundColumnRefExpression>().Binding();
        const auto &key = (side ? condition.GetLHS() : condition.GetRHS()).Cast<BoundColumnRefExpression>().Binding();
        const auto &ids = get.GetColumnIds();
        if (pos.table_index != get.table_index || pos.column_index >= ids.size() ||
            ids[pos.column_index].GetPrimaryIndex() != MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) continue;

        auto &input = join.children[1-side];
        input->ResolveOperatorTypes();
        auto inputs = input->GetColumnBindings();
        auto found = std::find(inputs.begin(), inputs.end(), key);
        if (found == inputs.end() || inputs.size() != input->types.size()) continue;
        const idx_t key_slot = found - inputs.begin();
        const auto old = join.GetColumnBindings();
        vector<ColumnIndex> columns;
        auto types = bind.source->types;
        vector<Identifier> names;
        for (auto &name : bind.source->names) names.emplace_back(name);
        for (auto &column : old) {
            if (column.table_index == get.table_index) {
                const auto &id = ids.at(column.column_index);
                if (id.HasChildren() || (id.IsVirtualColumn() && column != pos)) return;
                columns.emplace_back(column == pos ? types.size() + key_slot : id.GetPrimaryIndex());
            } else {
                auto it = std::find(inputs.begin(), inputs.end(), column);
                if (it == inputs.end()) return;
                columns.emplace_back(types.size() + (it - inputs.begin()));
            }
        }
        auto source = make_shared_ptr<TableScanSource>(*bind.source);
        source->key = key_slot;
        bind.source = std::move(source);
        vector<Identifier> input_names;
        for (idx_t i = 0; i < inputs.size(); ++i) input_names.emplace_back("input_" + to_string(i));
        names.insert(names.end(), input_names.begin(), input_names.end());
        types.insert(types.end(), input->types.begin(), input->types.end());
        TableFunction fn(Identifier("scandal_take"), {LogicalType::TABLE}, nullptr, TableScanBind);
        SetTakeCallbacks(fn);
        fn.verify_serialization = false;
        auto take = make_uniq<LogicalGet>(binder.GenerateTableIndex(), BoundTableFunction(fn),
                                         std::move(get.bind_data), std::move(types), std::move(names));
        take->input_table_types = input->types;
        take->input_table_names = std::move(input_names);
        take->SetColumnIds(std::move(columns));
        take->children.push_back(std::move(input));
        ColumnBindingReplacer remap;
        remap.AddReplacements(old, take->GetColumnBindings());
        remap.stop_operator = take.get();
        node = std::move(take);
        remap.VisitOperator(*root);
        return;
    }
}

void set_table_scan_limit(FunctionData *bind_data, idx_t output_limit) {
    auto &bind = bind_data->Cast<TableScanBindData>();
    bind.output_limit = output_limit;
}

bool has_ordinality(const LogicalGet &get) {
    return get.ordinality_idx.IsValid() || get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY;
}

bool is_table_scan(const BoundTableFunction &function) {
    return function.function == TableScanFunction;
}

void *table_scan_ffi_bind(const FunctionData *bind_data) {
    return GetFfiBind(bind_data);
}

extern "C" void *duckdb_vx_connection_store(duckdb_client_context context, duckdb_vx_data (*create)()) {
    try {
        auto &client = *reinterpret_cast<ClientContext *>(context);
        auto store = client.registered_state->GetOrCreate<ScanStore>("scandal_store", create);
        return store->data->DataPtr();
    } catch (...) {
        return nullptr;
    }
}

extern "C" duckdb_state duckdb_vx_register_table_scan(duckdb_database ffi_db,
                                                      const char *name,
                                                      const char *extension,
                                                      duckdb_vx_data registration,
                                                      idx_t extra_args,
                                                      const duckdb_vx_table_option *options,
                                                      size_t option_count,
                                                      bool replayable) {
    D_ASSERT(ffi_db && name && registration);
    const DatabaseWrapper &wrapper = *reinterpret_cast<DatabaseWrapper *>(ffi_db);
    DatabaseInstance &db = *wrapper.database->instance;
    try {
        shared_ptr<CData> owner(reinterpret_cast<CData *>(registration));
        auto info = make_shared_ptr<TableScanInfo>("scandal_" + string(name), extension, std::move(owner), extra_args);
        for (size_t i = 0; i < option_count; ++i) {
            const auto &opt = options[i];
            const auto type = opt.kind == DUCKDB_TYPE_BIGINT ? LogicalType::BIGINT
                            : opt.kind == DUCKDB_TYPE_UBIGINT ? LogicalType::UBIGINT
                                                              : LogicalType::VARCHAR;
            auto &target = opt.required ? info->required : info->options;
            target.emplace_back(opt.name, type);
        }
        TableFunctionSet functions {Identifier(info->name)};
        functions.AddFunction(MakeTableScan(info, extra_args, {LogicalType::VARCHAR}, replayable));
        if (info->lists_files) {
            functions.AddFunction(MakeTableScan(info, extra_args, {LogicalType::LIST(LogicalType::VARCHAR)}, replayable));
        }
        auto &catalog = Catalog::GetSystemCatalog(db);
        auto transaction = CatalogTransaction::GetSystemTransaction(db);
        CreateTableFunctionInfo create(std::move(functions));
        catalog.CreateFunction(transaction, create);
        vector<LogicalType> args {info->lists_files ? LogicalType::ANY : LogicalType::VARCHAR};
        for (const auto &entry : info->required) {
            args.push_back(entry.second);
        }
        Identifier rev_name("scandal_revision_" + string(name));
        TableFunction rev(rev_name, args, Revision, TableScanBind);
        rev.function_info = info;
        ScanOptions(rev, info, true);
        rev.init_global = [](ClientContext &, TableFunctionInitInput &) -> unique_ptr<GlobalTableFunctionState> {
            return make_uniq<RevisionState>();
        };
        CreateTableFunctionInfo rev_create(std::move(rev));
        catalog.CreateFunction(transaction, rev_create);
        args.emplace_back(LogicalType::TABLE);
        Identifier take_name("scandal_take_" + string(name));
        TableFunction fn(take_name, args, nullptr, TableScanBind);
        fn.function_info = info;
        SetTakeCallbacks(fn);
        ScanOptions(fn, info);
        CreateTableFunctionInfo take_create(std::move(fn));
        catalog.CreateFunction(transaction, take_create);
        return DuckDBSuccess;
    } catch (const std::exception &e) {
        DUCKDB_LOG_ERROR(db, "Failed to create the " + string(name) + " function: " + ErrorData(e).Message());
        return DuckDBError;
    }
}


extern "C" duckdb_value duckdb_vx_file_constant(duckdb_bind_result result, size_t index) {
    auto *values = reinterpret_cast<VortexBindResult *>(result)->constants;
    return values && index < values->size() ? reinterpret_cast<duckdb_value>(&(*values)[index]) : nullptr;
}


extern "C" bool duckdb_vx_union_by_name(duckdb_bind_result result) {
    return reinterpret_cast<VortexBindResult *>(result)->union_by_name;
}
