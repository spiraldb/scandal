// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#include "data.hpp"
#include "error.hpp"
#include "table_function.hpp"
#include "multi_file_reader.hpp"
#include "expr.h"
#include "vortex_duckdb.h"
#include "table_function.h"
#include "vortex.h"

#include "duckdb.h"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/enums/file_glob_options.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/storage/storage_index.hpp"
#include <limits>

using namespace std::string_literals;
constexpr column_t COLUMN_IDENTIFIER_FILE_INDEX = MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX;
constexpr column_t COLUMN_IDENTIFIER_FILE_ROW_NUMBER = MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER;

// This is a flaw of Duckdb API which doesn't allow passing non-const
// expressions. We never modify the value on Rust side.
static duckdb_vx_expr get_ffi_expr(const Expression &expr) {
    return reinterpret_cast<duckdb_vx_expr>(const_cast<Expression *>(&expr));
}

static void *get_ffi_bind(const FunctionData *bind_data) {
    return bind_data->Cast<MultiFileBindData>().bind_data->Cast<VortexBindData>().ffi_bind_data->DataPtr();
}

static void *get_scandal_ffi_bind(const LogicalGet &get) {
    return is_table_scan(get.function) ? table_scan_ffi_bind(get.bind_data.get())
                                       : get_ffi_bind(get.bind_data.get());
}

bool is_scandal_scan(const BoundTableFunction &function) {
    return is_vortex_scan(function) || is_table_scan(function);
}

bool is_multi_file_metadata_col(const LogicalGet &get, idx_t storage_idx) {
    if (is_table_scan(get.function)) {
        return false;
    }
    const auto &bind_data = get.bind_data->Cast<MultiFileBindData>();
    return SkipMultiFileReaderColumn(
        storage_idx, bind_data.reader_bind.filename_idx, bind_data.reader_bind.hive_partitioning_indexes);
}

bool unnest_pushdown(LogicalGet &get, const vector<UnnestColumn> &columns) {
    vector<size_t> indices;
    vector<duckdb_logical_type> types;
    for (const auto &col : columns) {
        if (IsVirtualColumn(col.storage)) {
            return false;
        }
        indices.push_back(col.storage);
        types.push_back(reinterpret_cast<duckdb_logical_type>(const_cast<LogicalType *>(&col.element)));
    }
    if (!duckdb_vx_unnest_pushdown(
            table_scan_ffi_bind(get.bind_data.get()), indices.data(), types.data(), types.size())) {
        return false;
    }
    const auto bindings = get.GetColumnBindings();
    for (const auto &col : columns) {
        get.returned_types[col.storage] = col.element;
        get.GetMutableColumnIds()[col.slot] = ColumnIndex(col.storage);
        for (idx_t pos = 0; pos < bindings.size() && pos < get.types.size(); ++pos) {
            if (bindings[pos].column_index == col.slot) {
                get.types[pos] = col.element;
            }
        }
    }
    return true;
}

bool unnest_pushdown_filter(const LogicalGet &get, const Expression &expr) {
    void *const ffi_bind = table_scan_ffi_bind(get.bind_data.get());
    duckdb_vx_error error_out = nullptr;
    const bool pushed = duckdb_vx_unnest_pushdown_filter(ffi_bind, get_ffi_expr(expr), &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }
    return pushed;
}

void unnest_set_projected_subfields(const LogicalGet &get, const vector<size_t> &subfields) {
    void *const ffi_bind = table_scan_ffi_bind(get.bind_data.get());
    duckdb_vx_unnest_set_projected_subfields(ffi_bind, subfields.data(), subfields.size());
}

bool aggregate_pushdown(ClientContext &, const TableFunctionUngroupedAggregateInput &input) {
    bool count_only = true;
    for (const auto &projection : input.projections) {
        const idx_t scan_index = projection.first;
        if (scan_index == COUNT_STAR_PROJ_IDX) {
            continue;
        }
        count_only = false;
        const idx_t primary_index = input.get.GetColumnIds()[scan_index].GetPrimaryIndex();
        if (is_multi_file_metadata_col(input.get, primary_index)) {
            return false;
        }
    }
    // The multi-file reader's first-file count describes only one member.
    // Keep its partition statistics path for count-only queries.
    if (count_only && !is_table_scan(input.get.function)) {
        return false;
    }
    // ClearFilters would drop filters Vortex doesn't see
    if (!is_table_scan(input.get.function) && input.get.table_filters.HasMultiColumnFilters()) {
        return false;
    }
    // DuckDB evaluates hive and filename filters per file by column_ids, which
    // the rewrite replaces. Hive columns may override file columns
    for (const auto &entry : input.get.table_filters) {
        const idx_t primary_index = input.get.GetColumnIds()[entry.GetIndex()].GetPrimaryIndex();
        if (is_multi_file_metadata_col(input.get, primary_index)) {
            return false;
        }
    }

    void *const ffi_bind = get_scandal_ffi_bind(input.get);
    duckdb_vx_error error_out = nullptr;
    const auto ffi_input =
        reinterpret_cast<duckdb_vx_agg_input>(const_cast<TableFunctionUngroupedAggregateInput *>(&input));
    const bool res = duckdb_table_function_pushdown_projection_aggregates(ffi_bind, ffi_input, &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }
    return res;
}

extern "C" bool duckdb_vx_scan_rows(const void *bind);

bool grouped_aggregate_pushdown(const LogicalGet &get,
                                const vector<unique_ptr<Expression>> &keys,
                                const vector<const char *> &measure_kinds,
                                const vector<unique_ptr<Expression>> &measure_exprs,
                                idx_t offset, idx_t limit, const vector<unique_ptr<Expression>> &predicates) {
    if (!is_table_scan(get.function)) {
        return false;
    }
    vector<duckdb_vx_expr> ffi_keys;
    ffi_keys.reserve(keys.size());
    for (const auto &k : keys) {
        ffi_keys.push_back(get_ffi_expr(*k));
    }
    vector<duckdb_vx_expr> ffi_measure_exprs;
    ffi_measure_exprs.reserve(measure_exprs.size());
    for (const auto &e : measure_exprs) {
        ffi_measure_exprs.push_back(e ? get_ffi_expr(*e) : nullptr);
    }
    vector<duckdb_vx_expr> ffi_predicates;
    for (const auto &predicate : predicates) { ffi_predicates.push_back(get_ffi_expr(*predicate)); }
    const auto &get_cols = get.GetColumnIds();
    vector<uint64_t> col_ids;
    col_ids.reserve(get_cols.size());
    for (const auto &c : get_cols) {
        if (!c.HasPrimaryIndex() || (c.HasChildren() &&
            (!duckdb_vx_scan_rows(table_scan_ffi_bind(get.bind_data.get())) ||
             get.table_filters.HasFilter(ProjectionIndex(col_ids.size())))) ||
            (IsVirtualColumn(c.GetPrimaryIndex()) && c.GetPrimaryIndex() != COLUMN_IDENTIFIER_EMPTY)) {
            return false;
        }
        col_ids.push_back(c.GetPrimaryIndex());
    }
    auto *ffi_filters = reinterpret_cast<duckdb_vx_table_filter_set>(
        const_cast<TableFilterSet *>(&get.table_filters));
    void *const ffi_bind = table_scan_ffi_bind(get.bind_data.get());
    duckdb_vx_error error_out = nullptr;
    const bool res = duckdb_table_function_pushdown_grouped_aggregates(ffi_bind,
                                                                       ffi_keys.data(),
                                                                       ffi_keys.size(),
                                                                       measure_kinds.data(),
                                                                       ffi_measure_exprs.data(),
                                                                       ffi_measure_exprs.size(),
                                                                       ffi_filters,
                                                                       col_ids.data(),
                                                                       col_ids.size(),
                                                                       offset, limit, ffi_predicates.data(), ffi_predicates.size(),
                                                                       &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }
    return res;
}

using FilterVec = vector<unique_ptr<Expression>>;

void pushdown_complex_filter(const LogicalGet &get, const FunctionData &bind_data, FilterVec &filters) {
    void *const ffi_bind = get_ffi_bind(&bind_data);
    duckdb_vx_error error_out = nullptr;

    for (auto iter = filters.begin(); iter != filters.end();) {
        auto copy = scan_filter(get, **iter);
        bool metadata = false;
        if (copy) {
            ExpressionIterator::VisitExpression<BoundColumnRefExpression>(*copy, [&](const auto &ref) {
                metadata |= is_multi_file_metadata_col(get, ref.Binding().column_index);
            });
        }
        if (!copy || metadata) {
            ++iter;
            continue;
        }
        duckdb_vx_expr ffi_expr = reinterpret_cast<duckdb_vx_expr>(copy.get());

        const bool pushed = duckdb_table_function_pushdown_complex_filter(ffi_bind, ffi_expr, &error_out);
        if (error_out) {
            throw BinderException(IntoErrString(error_out));
        }
        iter = pushed ? filters.erase(iter) : std::next(iter);
    }
}

InsertionOrderPreservingMap<string> to_string(TableFunctionToStringInput &input) {
    InsertionOrderPreservingMap<string> result;
    duckdb_vx_string_map ffi_map = reinterpret_cast<duckdb_vx_string_map>(&result);
    const void *const ffi_bind = get_ffi_bind(input.bind_data.get());
    result["Function"] = "Vortex Scan";
    duckdb_table_function_to_string(ffi_bind, ffi_map);
    return result;
}

bool is_vortex_scan(const BoundTableFunction &function) {
    return function.bind == MultiFileFunction<VortexReaderInterface>::MultiFileBind;
}

unique_ptr<MultiFileReader> get_multi_file_reader(const BoundTableFunction &) {
    return make_uniq<VortexMultiFileReader>();
}

unique_ptr<BaseStatistics> VortexRowGroup::GetColumnStatistics(const StorageIndex &storage_index) {
    const idx_t idx = storage_index.GetPrimaryIndex();
    if (idx >= columns.size()) {
        return {};
    }
    const MultiFileColumnDefinition &column = columns[idx];

    duckdb_column_statistics statistics = {};
    const void *const ffi_footer_ptr = ffi_footer->DataPtr();
    if (!duckdb_footer_get_statistics(ffi_footer_ptr, idx, &statistics)) {
        return {};
    }

    unique_ptr<BaseStatistics> stats = to_duckdb_statistics(statistics);
    if (stats && stats->GetType() != column.type) {
        return {};
    }
    return stats;
}

static vector<PartitionStatistics> get_partition_stats(ClientContext &, GetPartitionStatsInput &input) {
    const MultiFileBindData &bind_data = input.bind_data->Cast<MultiFileBindData>();
    void *const ffi_bind = get_ffi_bind(input.bind_data.get());

    const auto &reader = bind_data.bind_data->Cast<VortexBindData>();
    if (reader.missing_footer || !duckdb_table_function_can_get_partition_stats(ffi_bind)) {
        return {};
    }

    vector<OpenFileInfo> files = bind_data.file_list->GetAllFiles();
    vector<PartitionStatistics> result(files.size());
    idx_t row_start = 0;
    uint64_t count = 0;
    duckdb_vx_error error = nullptr;
    for (size_t i = 0; i < files.size(); ++i) {
        const std::string_view path = files[i].path;
        duckdb_vx_data raw = duckdb_footer_get_cached(path.data(), path.size(), &count, &error);
        unique_ptr<CData> cdata(reinterpret_cast<CData *>(raw));
        if (error) {
            throw BinderException(IntoErrString(error));
        }
        if (!cdata) {
            reader.missing_footer = true;
            return {};
        }

        PartitionStatistics &stats = result[i];
        stats.row_start = row_start;
        stats.count = count;
        stats.count_type = CountType::COUNT_EXACT;
        row_start += count;
        stats.partition_row_group = make_shared_ptr<VortexRowGroup>(std::move(cdata), bind_data.columns);
    }
    return result;
}

static void serialize(Serializer &serializer,
                      const optional_ptr<FunctionData> base_bind_data,
                      const BoundTableFunction &) {
    if (!dynamic_cast<BinarySerializer *>(&serializer)) {
        throw SerializationException("Vortex table function needs a binary serializer");
    }
    const MultiFileBindData &bind_data = base_bind_data->Cast<MultiFileBindData>();
    vector<OpenFileInfo> open_files = bind_data.file_list->GetAllFiles();
    vector<string> files(open_files.size());
    for (size_t i = 0; i < files.size(); ++i) {
        files[i] = open_files[i].path;
    }

    serializer.WriteProperty(100, "files", files);
    serializer.WriteProperty(101, "types", bind_data.types);
    serializer.WriteProperty(102, "names", bind_data.names);
    serializer.WriteProperty(103, "file_options", bind_data.file_options);

    serialize_scan_state(serializer, get_ffi_bind(base_bind_data.get()));
}

static unique_ptr<FunctionData> deserialize(Deserializer &deserializer, BoundTableFunction &) {
    if (!dynamic_cast<BinaryDeserializer *>(&deserializer)) {
        throw SerializationException("Vortex table function needs a binary deserializer");
    }
    auto &context = deserializer.Get<ClientContext &>();
    auto files = deserializer.ReadProperty<vector<string>>(100, "files");
    auto types = deserializer.ReadProperty<vector<LogicalType>>(101, "types");
    auto names = StringsToIdentifiers(deserializer.ReadProperty<vector<string>>(102, "names"));
    auto file_options = deserializer.ReadProperty<MultiFileOptions>(103, "file_options");
    string state = deserializer.ReadPropertyWithDefault<string>(104, "vortex_state");

    vector<Value> file_values;
    file_values.reserve(files.size());
    for (const string &path : files) {
        file_values.emplace_back(path);
    }
    FileGlobInput glob_input(FileGlobOptions::FALLBACK_GLOB, "vortex");
    glob_input.allow_empty = true; // We must allow a list reduced to 0 files

    auto multi_file_reader = make_uniq<VortexMultiFileReader>();
    Value list_input = Value::LIST(LogicalType::VARCHAR, std::move(file_values));
    auto file_list = multi_file_reader->CreateFileList(context, list_input, glob_input);
    auto bind_data = MultiFileFunction<VortexReaderInterface>::MultiFileBindInternal( //
        context,
        std::move(multi_file_reader),
        std::move(file_list),
        types,
        names,
        std::move(file_options),
        make_uniq<BaseFileReaderOptions>(),
        make_uniq<VortexReaderInterface>());
    if (state.empty()) {
        return bind_data;
    }

    auto &mf_bind = bind_data->Cast<MultiFileBindData>();
    deserialize_scan_state(get_ffi_bind(bind_data.get()), state, mf_bind.types);
    return bind_data;
}

static bool projection_expression_pushdown(ClientContext &,
                                           const TableFunctionProjectionExpressionInput &input) {
    duckdb_vx_expr ffi_expr = get_ffi_expr(input.expr);
    void *const ffi_bind = get_ffi_bind(input.get.bind_data.get());
    duckdb_vx_error error_out = nullptr;

    const auto &column = input.get.GetColumnIds()[input.column_index];
    if (column.HasChildren() || !column.HasPrimaryIndex() ||
        is_multi_file_metadata_col(input.get, column.GetPrimaryIndex())) return false;
    const idx_t column_id = column.GetPrimaryIndex();

    const bool ret =
        duckdb_table_function_pushdown_projection_expression(ffi_bind, ffi_expr, column_id, &error_out);
    if (error_out) {
        throw BinderException(IntoErrString(error_out));
    }

    if (ret) {
        MultiFileBindData &bind_data = input.get.bind_data->Cast<MultiFileBindData>();
        bind_data.types[column_id] = input.expr.GetReturnType();
        bind_data.columns[column_id].type = input.expr.GetReturnType();
    }

    return ret;
}

duckdb_state register_table_function(DatabaseInstance &db, LogicalType parameter, const std::string &name) {
    MultiFileFunction<VortexReaderInterface> fn {Identifier(name)};
    FunctionSignature signature;
    signature.AddPositionalOnly("path", std::move(parameter));
    signature.WithTypedKwargs("options", [](TypedKwargs &options) {
        options.Add("filename", LogicalType::ANY)
            .Add("allow_empty", LogicalType::BOOLEAN)
            .Add("hive_partitioning", LogicalType::BOOLEAN);
    });
    fn.GetSignature() = std::move(signature);

    fn.filter_pushdown = true;
    fn.filter_prune = true;

    fn.pushdown_expression = [](auto &, const auto &, Expression &expression) {
        return duckdb_table_function_pushdown_expression(reinterpret_cast<duckdb_vx_expr>(&expression));
    };
    fn.pushdown_complex_filter = [](auto &, auto &get, FunctionData *bind_data, FilterVec &filters) {
        pushdown_complex_filter(get, *bind_data, filters);
    };
    fn.projection_expression_pushdown = projection_expression_pushdown;
    fn.to_string = to_string;

    fn.late_materialization = true;
    // Columns that uniquely identify a row for deferred re-fetch in a multi
    // file scan: (file index, row number in file).
    fn.get_row_id_columns = [](auto &, auto) -> vector<column_t> {
        return {COLUMN_IDENTIFIER_FILE_INDEX, COLUMN_IDENTIFIER_FILE_ROW_NUMBER};
    };

    fn.get_partition_stats = get_partition_stats;
    fn.statistics_extended = MultiFileFunction<VortexReaderInterface>::MultiFileScanStatsExtended;
    fn.get_multi_file_reader = get_multi_file_reader;

    fn.serialize = serialize;
    fn.deserialize = deserialize;

    try {
        auto &system_catalog = Catalog::GetSystemCatalog(db);
        auto data = CatalogTransaction::GetSystemTransaction(db);
        CreateTableFunctionInfo tf_info(fn);
        tf_info.on_conflict = OnCreateConflict::ALTER_ON_CONFLICT;
        system_catalog.CreateFunction(data, tf_info);
    } catch (const std::exception &e) {
        ErrorData data(e);
        DUCKDB_LOG_ERROR(db, "Failed to create Vortex table function:\t" + data.Message());
        return DuckDBError;
    }
    return DuckDBSuccess;
}

extern "C" duckdb_state duckdb_vx_register_version_function(duckdb_database ffi_db, const char *version) {
    D_ASSERT(ffi_db);
    D_ASSERT(version);
    const DatabaseWrapper &wrapper = *reinterpret_cast<DatabaseWrapper *>(ffi_db);
    DatabaseInstance &db = *wrapper.database->instance;

    unique_ptr<ParsedExpression> expr = ConstantExpression::FromValue(version);
    CreateMacroInfo info(CatalogType::MACRO_ENTRY);
    info.macros.emplace_back(make_uniq<ScalarMacroFunction>(std::move(expr)));
    info.SetQualifiedName({{DEFAULT_SCHEMA}, "vortex_version"});
    info.internal = true; // only internals allowed in system catalog

    try {
        auto data = CatalogTransaction::GetSystemTransaction(db);
        Catalog::GetSystemCatalog(db).CreateFunction(data, info);
    } catch (const std::exception &e) {
        ErrorData data(e);
        DUCKDB_LOG_ERROR(db, "Failed to create the vortex_version macro:\t" + data.Message());
        return DuckDBError;
    }
    return DuckDBSuccess;
}

extern "C" duckdb_state duckdb_vx_register_table_functions(duckdb_database ffi_db) {
    D_ASSERT(ffi_db);
    const DatabaseWrapper &wrapper = *reinterpret_cast<DatabaseWrapper *>(ffi_db);
    DatabaseInstance &db = *wrapper.database->instance;

    for (LogicalType type : {LogicalType(LogicalType::VARCHAR), LogicalType::LIST(LogicalType::VARCHAR)}) {
        for (const std::string &name : {"read_vortex"s, "vortex_scan"s}) {
            if (register_table_function(db, type, name) == DuckDBError) {
                return DuckDBError;
            }
        }
    }
    return DuckDBSuccess;
}
