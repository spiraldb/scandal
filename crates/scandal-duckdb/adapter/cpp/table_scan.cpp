// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include <algorithm>
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/planner/expression_iterator.hpp"

#include "data.hpp"
#include "error.hpp"
#include "scan_state.hpp"
#include "expr.h"
#include "join_filter.hpp"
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

namespace {

struct ScanStore final : ClientContextState {
    explicit ScanStore(duckdb_vx_data (*create)()) : data(reinterpret_cast<CData *>(create())) {
    }
    unique_ptr<CData> data;
};

// DuckDB's catalog and bound function copies share ownership of the Rust factory.
struct TableScanInfo final : TableFunctionInfo {
    TableScanInfo(string name_p, const char *extension_p, shared_ptr<CData> registration_p, bool next_p, idx_t extra_args_p)
        : name(std::move(name_p)), lists_files(extension_p != nullptr),
          extension(extension_p ? extension_p : ""), registration(std::move(registration_p)),
          next(next_p), extra_args(extra_args_p) {
    }

    string name;
    bool lists_files;
    string extension;
    shared_ptr<CData> registration;
    bool next;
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
        return make_uniq<TableScanBindData>(unique_ptr<CData>(reinterpret_cast<CData *>(copy)), source);
    }

    bool Equals(const FunctionData &other) const override {
        return ffi_table.get() == other.Cast<TableScanBindData>().ffi_table.get();
    }

    /// The table's bind state: its files, and the scan bind state below.
    unique_ptr<CData> ffi_table;
    /// The scan bind state inside `ffi_table`, which the shared pushdowns take.
    void *ffi_bind = nullptr;
    shared_ptr<const TableScanSource> source;
    // Only valid below this plan's LIMIT. A copied or deserialized scan can
    // run without the optimization because DuckDB still applies the LIMIT.
    idx_t output_limit = DConstants::INVALID_INDEX;
    idx_t estimated_matches = 0;
};

struct TableScanGlobalState final : GlobalTableFunctionState {
    vector<JoinFilter> filters;
    idx_t MaxThreads() const override {
        return max_threads;
    }

    unique_ptr<CData> ffi_global;
    idx_t max_threads = 1;
};

struct RevisionState final : GlobalTableFunctionState {
    bool finished = false;
};

struct TableScanLocalState final : LocalTableFunctionState {
    unique_ptr<CData> ffi_local;
};

struct TakeState final : LocalTableFunctionState {
    unique_ptr<CData> ffi_local;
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
    bool uses_snapshot = false;
    bool has_row_ids = false;
    duckdb_vx_error error = nullptr;
    const duckdb_vx_data ffi_table = duckdb_table_scan_bind(info.registration->DataPtr(),
                                                            reinterpret_cast<duckdb_client_context>(&context),
                                                            paths.data(),
                                                            path_lens.data(),
                                                            paths.size(),
                                                            args.data(),
                                                            arg_lens.data(),
                                                            args.size(),
                                                            binder ? &uses_snapshot : nullptr,
                                                            &has_row_ids,
                                                            revision || !position.empty(),
                                                            reinterpret_cast<duckdb_bind_result>(&result),
                                                            &error);
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    unique_ptr<CData> table(reinterpret_cast<CData *>(ffi_table));
    // DuckDB may eliminate a join using these bounds. A prepared plan cannot
    // carry the proof across file replacements, even if no scan survives.
    if (uses_snapshot) {
        binder->SetAlwaysRequireRebind();
    }
    auto source = make_shared_ptr<TableScanSource>();
    source->positioned = has_row_ids && std::none_of(names.begin(), names.end(), [](const Identifier &name) {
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
    if (info.next && option != input.named_parameters.end()) {
        if (option->second.IsNull() || (position = StringValue::Get(option->second)).empty()) {
            throw BinderException("Expected a position column name");
        }
        input.named_parameters.erase(option);
    }
    auto rev = input.named_parameters.find(Identifier("revision"));
    string expected;
    if (info.next && rev != input.named_parameters.end()) {
        if (position.empty() || rev->second.IsNull() || (expected = StringValue::Get(rev->second)).empty()) {
            throw BinderException("revision requires a position name and a saved revision");
        }
        input.named_parameters.erase(rev);
    }
    const idx_t args = !input.input_table_types.empty() ? 1 + info.extra_args : input.inputs.size();
    for (idx_t idx = (info.lists_files || info.next) ? 1 : 0; idx < args; idx++) {
        if (input.inputs.at(idx).IsNull()) {
            if (info.next) {
                throw BinderException("%s: %s must not be NULL", info.name, info.required.at(idx - 1).first);
            }
            throw BinderException("%s: argument %llu must not be NULL", info.name, idx + 1);
        }
        if (info.next) {
            arg_values.push_back(input.inputs[idx].ToString());
        } else {
            arg_values.push_back(StringValue::Get(input.inputs[idx]));
        }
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
    if (info.next && !info.lists_files) {
        if (input.inputs.at(0).IsNull()) {
            throw BinderException("%s: path must not be NULL", info.name);
        }
        files.push_back(StringValue::Get(input.inputs.at(0)));
    } else if (info.lists_files) {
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
        if (info.next && !files.empty()) {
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
        throw SerializationException("Scandal table scan needs a binary serializer");
    }
    const auto &bind = data->Cast<TableScanBindData>();
    serializer.WriteProperty(100, "files", bind.source->files);
    serializer.WriteProperty(101, "args", bind.source->args);
    serializer.WriteProperty(102, "types", bind.source->types);
    serializer.WriteProperty(103, "names", bind.source->names);
    serialize_scan_state(serializer, bind.ffi_bind);
    serializer.WriteProperty(106, "constants", bind.source->constants);
    serializer.WriteProperty(107, "union_by_name", bind.source->union_by_name);
}

unique_ptr<FunctionData> TableScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
    if (!dynamic_cast<BinaryDeserializer *>(&deserializer)) {
        throw SerializationException("Scandal table scan needs a binary deserializer");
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
        throw SerializationException("Scandal table schema changed since the scan was bound");
    }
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
                                                         TableFunctionInitInput &input) {
    const TableScanBindData &bind = input.bind_data->Cast<TableScanBindData>();

    vector<idx_t> column_ids(input.column_ids.begin(), input.column_ids.end());
    vector<idx_t> extracts;
    if (duckdb_vx_next_rows(bind.ffi_bind)) {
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
    auto result = make_uniq<TableScanGlobalState>();
    duckdb_vx_data ffi_global;
    {
        JoinScope scope(result->filters, &result->filters);
        ffi_global = duckdb_table_scan_init_global(
            bind.ffi_table->DataPtr(), &ffi_input, bind.output_limit, bind.estimated_matches, &error);
    }
    if (error) {
        throw BinderException(IntoErrString(error));
    }
    result->ffi_global = unique_ptr<CData>(reinterpret_cast<CData *>(ffi_global));
    result->max_threads = duckdb_table_scan_max_threads(result->ffi_global->DataPtr());
    return result;
}

unique_ptr<LocalTableFunctionState> TableScanInitLocal(ExecutionContext &,
                                                       TableFunctionInitInput &,
                                                       GlobalTableFunctionState *global_state) {
    const TableScanGlobalState &global = global_state->Cast<TableScanGlobalState>();
    duckdb_vx_error error = nullptr;
    const duckdb_vx_data ffi_local = duckdb_table_scan_init_local(global.ffi_global->DataPtr(), &error);
    if (error) {
        throw InvalidInputException(IntoErrString(error));
    }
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
        duckdb_vx_scan_status status;
        {
            JoinScope scope(global.filters);
            status = duckdb_table_scan_scan(
                global.ffi_global->DataPtr(),
                local.ffi_local->DataPtr(),
                reinterpret_cast<duckdb_data_chunk>(&output),
                reinterpret_cast<duckdb_vx_async_tasks>(&tasks),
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
            throw InternalException("unknown Scandal scan status");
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
    const auto facts = duckdb_table_scan_statistics(bind.ffi_table->DataPtr(), index);
    const auto &v = right->Cast<BoundConstantExpression>().GetValue();
    return facts.has_bounds && !v.IsNull() &&
           (v < Value::Numeric(v.type(), facts.minimum) || v > Value::Numeric(v.type(), facts.maximum));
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

void TableScanPushdownComplexFilter(ClientContext &,
                                    LogicalGet &get,
                                    FunctionData *bind_data,
                                    vector<unique_ptr<Expression>> &filters) {
    const auto &bind = bind_data->Cast<TableScanBindData>();
    void *const ffi_bind = GetFfiBind(bind_data);
    duckdb_vx_error error = nullptr;
    for (auto iter = filters.begin(); iter != filters.end();) {
        if (!bind.source->position.empty() && UsesPosition(get, **iter)) {
            if (duckdb_position_expression(ffi_bind, reinterpret_cast<duckdb_vx_expr>(iter->get()))) {
                iter = filters.erase(iter);
            } else {
                ++iter;
            }
            continue;
        }
        if (OutsideDomain(get, bind, **iter)) {
            ++iter;
            continue;
        }
        // Leave single-column IS [NOT] NULL in DuckDB's filters when
        // TableScanStatistics proves `no_nulls` (single-file `null_count == 0`
        // or a pinned non-nullable schema). DuckDB knows exact selectivity
        // (1.0 / 0.0) and simplifies `IS NOT DISTINCT FROM` to `=` (unlocking
        // dynamic join filters, e.g. TPC-H Q4). Nullable columns MUST be erased
        // into Scandal so DuckDB does not multiply its default 0.2 selectivity
        // on top of Scandal's exact null-fraction estimate.
        const auto type = (*iter)->GetExpressionType();
        if (type == ExpressionType::OPERATOR_IS_NOT_NULL || type == ExpressionType::OPERATOR_IS_NULL) {
            const auto &op = (*iter)->Cast<BoundOperatorExpression>();
            const auto &children = op.GetChildren();
            if (children.size() == 1 &&
                children[0]->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
                const auto &col_ref = children[0]->Cast<BoundColumnRefExpression>();
                const auto &col_ids = get.GetColumnIds();
                const auto col_idx = col_ref.Binding().column_index;
                if (col_ref.Binding().table_index == get.table_index && col_idx < col_ids.size() &&
                    !col_ids[col_idx].HasChildren()) {
                    const auto primary = col_ids[col_idx].GetPrimaryIndex();
                    if (primary < bind.source->types.size() &&
                        duckdb_table_scan_statistics(bind.ffi_table->DataPtr(), primary).no_nulls) {
                        iter = std::next(iter);
                        continue;
                    }
                }
            }
        }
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

unique_ptr<BaseStatistics> TableScanStatistics(ClientContext &, const FunctionData *data, column_t column) {
    const auto &bind = data->Cast<TableScanBindData>();
    if (column >= bind.source->types.size()) {
        return nullptr;
    }
    const auto facts = duckdb_table_scan_statistics(bind.ffi_table->DataPtr(), column);
    const auto &type = bind.source->types[column];
    if (!facts.has_bounds && !facts.no_nulls && !facts.low && !facts.distinct) {
        return nullptr;
    }
    auto stats = BaseStatistics::CreateUnknown(type);
    if (facts.no_nulls) {
        stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
    }
    if (facts.has_bounds) {
        const auto bound = [&](int64_t n) {
            if (type.id() == LogicalTypeId::DECIMAL) {
                return Value::DECIMAL(n, DecimalType::GetWidth(type), DecimalType::GetScale(type));
            }
            if (type.id() == LogicalTypeId::DATE) {
                return Value::DATE(date_t(NumericCast<int32_t>(n)));
            }
            return Value::Numeric(type, n);
        };
        NumericStats::SetMin(stats, bound(facts.minimum));
        NumericStats::SetMax(stats, bound(facts.maximum));
    }
    if (facts.low && type.id() == LogicalTypeId::VARCHAR) {
        const string_t low(reinterpret_cast<const char *>(facts.low), facts.low_len);
        const string_t high(reinterpret_cast<const char *>(facts.high), facts.high_len);
        if (low == high) {
            // Coincident inclusive bounds prove a constant even if rounded.
            stats = BaseStatistics::FromConstant(Value(low.GetString()));
            if (!facts.no_nulls) {
                stats.SetHasNull();
            }
        } else {
            StringStats::SetMin(stats, low, StringStatsType::TRUNCATED_STATS);
            StringStats::SetMax(stats, high, StringStatsType::TRUNCATED_STATS);
        }
    }

    // Join estimation needs the input domain even when this scan
    // already reports the output population of an absorbed filter.
    if (facts.distinct) {
        stats.SetDistinctCount(facts.distinct);
    }
    return stats.ToUnique();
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

double
TableScanProgress(ClientContext &, const FunctionData *, const GlobalTableFunctionState *global_state) {
    const TableScanGlobalState &global = global_state->Cast<TableScanGlobalState>();
    return duckdb_table_scan_progress(global.ffi_global->DataPtr());
}

void TableScanMetrics(TableFunctionGetMetricsInput &input) {
    if (!input.global_state) {
        return;
    }
    const auto &global = input.global_state->Cast<TableScanGlobalState>();
    InsertionOrderPreservingMap<string> result;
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

// A pipeline worker owns its Gather and one copied input. DuckDB may
// recycle the input as soon as NEED_MORE_INPUT is returned.
unique_ptr<LocalTableFunctionState> TakeLocal(ExecutionContext &, TableFunctionInitInput &input, GlobalTableFunctionState *) {
    auto local = make_uniq<TakeState>();
    duckdb_vx_error error = nullptr;
    auto &types = input.bind_data->Cast<TableScanBindData>().source->types;
    for (auto id : input.column_ids) {
        local->outputs.push_back(id);
        if (id < types.size()) {
            local->fields.push_back(id);
            local->payload_types.push_back(types[id]);
        }
    }
    local->ffi_local.reset(reinterpret_cast<CData *>(duckdb_table_take_init(&error)));
    if (error) {
        throw IOException(IntoErrString(error));
    }
    return local;
}

void Deliver(ExecutionContext &ctx, TableFunctionInput &data, const vector<uint64_t> &ids, DataChunk &output) {
    auto &bind = data.bind_data->Cast<TableScanBindData>();
    auto &local = data.local_state->Cast<TakeState>();
    auto input = std::move(local.pending);
    DataChunk payload;
    if (!local.fields.empty()) {
        payload.Initialize(ctx.client, local.payload_types);
    }
    auto previous = input ? input->size() : 0;
    SelectionVector keep(previous);
    duckdb_vx_error error = nullptr;
    auto count = duckdb_table_take(bind.ffi_table->DataPtr(), reinterpret_cast<duckdb_client_context>(&ctx.client),
                      local.ffi_local->DataPtr(), local.fields.data(), local.fields.size(), local.announcement++, ids.data(), ids.size(),
                      reinterpret_cast<duckdb_data_chunk>(&payload), keep.data(), previous, &error);
    if (error) {
        throw IOException(IntoErrString(error));
    }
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
    Deliver(ctx, data, ids, output);
    auto &pending = data.local_state->Cast<TakeState>().pending;
    pending = make_uniq<DataChunk>();
    pending->Initialize(ctx.client, input.GetTypes());
    input.Copy(*pending);
    return OperatorResultType::NEED_MORE_INPUT;
}

void ScanOptions(TableFunction &fn, const shared_ptr<TableScanInfo> &info, bool revision = false) {
    for (idx_t i = 0; i < info->required.size(); ++i) {
        auto &parameter = fn.GetSignature().GetParameter(i + 1);
        parameter.SetName(Identifier(info->required[i].first));
        parameter.SetType(info->required[i].second);
    }
    if (!info->next) {
        return;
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

TableFunction MakeTableScan(const shared_ptr<TableScanInfo> &info, idx_t extra_args,
                            vector<LogicalType> arguments, bool replayable) {
    for (idx_t idx = 0; idx < extra_args; idx++) {
        arguments.emplace_back(info->next ? info->required.at(idx).second : LogicalType::VARCHAR);
    }
    TableFunction fn(Identifier(info->name), std::move(arguments), TableScanFunction, TableScanBind);
    ScanOptions(fn, info);
    fn.function_info = info;
    fn.init_global = TableScanInitGlobal;
    fn.init_local = TableScanInitLocal;
    // Both snapshot and execution roots use ScanOrder::Unordered. Claiming
    // insertion order can force DuckDB to run the source on one worker.
    fn.order_preservation_type = OrderPreservationType::NO_ORDER;
    fn.projection_pushdown = true;
    fn.projection_expression_pushdown = TableScanPushdownProjectionExpression;
    fn.filter_pushdown = true;
    fn.filter_prune = true;
    fn.pushdown_expression = [](auto &, const auto &, Expression &expression) {
        return duckdb_table_function_pushdown_expression(reinterpret_cast<duckdb_vx_expr>(&expression));
    };
    fn.pushdown_complex_filter = TableScanPushdownComplexFilter;
    fn.cardinality = TableScanCardinality;
    fn.statistics = TableScanStatistics;
    fn.table_scan_progress = TableScanProgress;
    fn.to_string = TableScanToString;
    fn.get_metrics = TableScanMetrics;
    if (replayable) {
        fn.serialize = TableScanSerialize;
        fn.deserialize = TableScanDeserialize;
    }
    fn.get_virtual_columns = TableScanVirtualColumns;

    return fn;
}

} // namespace

void set_table_scan_limit(FunctionData *bind_data, idx_t output_limit, idx_t estimated_matches) {
    auto &bind = bind_data->Cast<TableScanBindData>();
    bind.output_limit = output_limit;
    bind.estimated_matches = estimated_matches;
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
        auto store = client.registered_state->GetOrCreate<ScanStore>("scandal_next_store", create);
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
                                                      bool next,
                                                      const duckdb_vx_table_option *options,
                                                      size_t option_count,
                                                      bool replayable) {
    D_ASSERT(ffi_db && name && registration);
    const DatabaseWrapper &wrapper = *reinterpret_cast<DatabaseWrapper *>(ffi_db);
    DatabaseInstance &db = *wrapper.database->instance;
    try {
        shared_ptr<CData> owner(reinterpret_cast<CData *>(registration));
        auto info = make_shared_ptr<TableScanInfo>(next ? "next_" + string(name) : string(name), extension, std::move(owner), next, extra_args);
        for (size_t i = 0; i < option_count; ++i) {
            const auto &opt = options[i];
            const auto type = opt.kind == DUCKDB_TYPE_BIGINT ? LogicalType::BIGINT
                            : opt.kind == DUCKDB_TYPE_UBIGINT ? LogicalType::UBIGINT
                                                              : LogicalType::VARCHAR;
            auto &target = opt.required ? info->required : info->options;
            target.emplace_back(opt.name, type);
        }
        TableFunctionSet functions {Identifier(info->name)};
        if (info->lists_files || info->next) {
            functions.AddFunction(MakeTableScan(info, extra_args, {LogicalType::VARCHAR}, replayable));
            if (info->lists_files) {
                functions.AddFunction(MakeTableScan(info, extra_args, {LogicalType::LIST(LogicalType::VARCHAR)}, replayable));
            }
        } else {
            functions.AddFunction(MakeTableScan(info, extra_args, {}, false));
        }
        auto &catalog = Catalog::GetSystemCatalog(db);
        auto transaction = CatalogTransaction::GetSystemTransaction(db);
        CreateTableFunctionInfo create(std::move(functions));
        catalog.CreateFunction(transaction, create);
        if (info->next) {
            vector<LogicalType> args {info->lists_files ? LogicalType::ANY : LogicalType::VARCHAR};
            for (const auto &entry : info->required) {
                args.push_back(entry.second);
            }
            Identifier rev_name("next_revision_" + string(name));
            TableFunction rev(rev_name, args, Revision, TableScanBind);
            rev.function_info = info;
            ScanOptions(rev, info, true);
            rev.init_global = [](ClientContext &, TableFunctionInitInput &) -> unique_ptr<GlobalTableFunctionState> {
                return make_uniq<RevisionState>();
            };
            CreateTableFunctionInfo rev_create(std::move(rev));
            catalog.CreateFunction(transaction, rev_create);
            args.emplace_back(LogicalType::TABLE);
            Identifier take_name("next_take_" + string(name));
            TableFunction fn(take_name, args, nullptr, TableScanBind);
            fn.function_info = info;
            fn.projection_pushdown = true;
            fn.init_local = TakeLocal;
            fn.in_out_function = Take;
            fn.in_out_function_final = [](ExecutionContext &ctx, TableFunctionInput &data, DataChunk &output) {
                if (data.local_state->Cast<TakeState>().pending) {
                    Deliver(ctx, data, {}, output);
                }
                return OperatorFinalizeResultType::FINISHED;
            };
            ScanOptions(fn, info);
            CreateTableFunctionInfo take_create(std::move(fn));
            catalog.CreateFunction(transaction, take_create);
        }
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
