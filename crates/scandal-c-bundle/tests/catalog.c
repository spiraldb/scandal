#include "api.h"

static bool equal(scandal_bytes a, scandal_bytes b)
{
    return a.len == b.len && !memcmp(a.data, b.data, a.len);
}

/* Resolve one Delta commit with only its path available from the listing. */
static void delta(scandal_session *session, scandal_formats *formats, size_t file_size)
{
    size_t indices[] = {SIZE_MAX, SIZE_MAX};
    for (size_t i = 0; i < scandal_formats_len(formats); ++i) {
        scandal_source *source = scandal_formats_source(formats, i);
        scandal_bytes name = scandal_source_name(source);
        if (equal(name, BYTES("delta"))) {
            CHECK(scandal_source_is_table(source));
            CHECK(scandal_source_options_len(source) >= 1);
            scandal_option_spec spec = scandal_source_option(source, 0);
            CHECK(equal(spec.name, BYTES("version")) && spec.kind == SCANDAL_UNSIGNED);
            indices[0] = i;
        }
        if (equal(name, BYTES("parquet"))) {
            CHECK(!scandal_source_is_table(source));
            CHECK(scandal_source_extensions_len(source) >= 1);
            CHECK(equal(scandal_source_extension(source, 0), BYTES("parquet")));
            scandal_format *f = scandal_source_format(source, NULL, 0, &err);
            CHECK(f);
            scandal_format_free(f);
            indices[1] = i;
        }
        scandal_source_free(source);
    }
    CHECK(indices[0] < indices[1] && indices[1] != SIZE_MAX);
    scandal_formats *subset = scandal_formats_select(formats, indices, 2, &err);
    CHECK(subset && scandal_formats_len(subset) == 2);
    scandal_source *source = scandal_formats_source(subset, 0);
    scandal_option version = {.name = BYTES("version"), .value = BYTES("0")};
    scandal_lookup *lookup = scandal_source_open_table(source, BYTES("/orders"), &version, 1,
                                                       subset, session, scandal_object_store(), &err);
    scandal_source_free(source);
    scandal_formats_free(subset);
    CHECK(lookup && scandal_lookup_question(lookup) == SCANDAL_LIST);
    CHECK(equal(scandal_lookup_path(lookup, 0), BYTES("/orders/_delta_log")));
    scandal_entry entry = {.path = BYTES("/orders/_delta_log/00000000000000000000.json")};
    CHECK(scandal_lookup_list(lookup, &entry, 1, &err));
    CHECK(scandal_lookup_question(lookup) == SCANDAL_SIZES);
    CHECK(scandal_lookup_paths_len(lookup) == 1);
    CHECK(equal(scandal_lookup_path(lookup, 0), entry.path));
    char log[1024];
    int n = snprintf(log, sizeof(log),
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n"
        "{\"metaData\":{\"format\":{\"provider\":\"parquet\"},\"partitionColumns\":[],"
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{\\\"name\\\":\\\"amount\\\","
        "\\\"type\\\":\\\"long\\\",\\\"nullable\\\":false,\\\"metadata\\\":{}}]}\"}}\n"
        "{\"add\":{\"path\":\"orders.parquet\",\"size\":%zu,\"partitionValues\":{},"
        "\"stats\":\"{\\\"numRecords\\\":4}\"}}\n", file_size);
    CHECK(n > 0 && (size_t)n < sizeof(log));
    scandal_size size = {.present = true, .size = n};
    CHECK(scandal_lookup_sizes(lookup, &size, 1, &err));
    CHECK(scandal_lookup_question(lookup) == SCANDAL_READ);
    CHECK(!scandal_lookup_immutable(lookup));
    CHECK(equal(scandal_lookup_path(lookup, 0), entry.path));
    scandal_load *load = scandal_lookup_load(lookup, 0, NULL, &err);
    CHECK(load);
    scandal_span span = {.len = n};
    scandal_buffer data = {.data = (const uint8_t *)log, .len = n};
    CHECK(scandal_load_supply(load, span, &data, &err));
    CHECK(scandal_load_step(load, &err) == SCANDAL_DONE);
    CHECK(scandal_lookup_loaded(lookup, load, &err));
    CHECK(scandal_lookup_question(lookup) == SCANDAL_READY);
    scandal_table *table = scandal_lookup_table(lookup);
    CHECK(table && !scandal_lookup_plan(lookup));
    scandal_lookup_free(lookup);
    scandal_message *dtype = scandal_table_dtype(table, &err);
    CHECK(dtype && scandal_message_bytes(dtype).len);
    scandal_message_free(dtype);
    scandal_cardinality rows = scandal_table_rows(table);
    CHECK(rows.known && rows.exact && rows.rows == 4);
    lookup = scandal_table_plan(table, (scandal_bytes){0}, &err);
    scandal_table_free(table);
    CHECK(lookup && scandal_lookup_question(lookup) == SCANDAL_READY);
    scandal_plan *plan = scandal_lookup_plan(lookup);
    scandal_lookup_free(lookup);
    CHECK(plan && scandal_plan_objects_len(plan) == 1);
    CHECK(equal(scandal_plan_object(plan, 0).object.name, BYTES("/orders/orders.parquet")));
    scandal_plan_free(plan);
}

void catalog(scandal_session *session, scandal_formats *formats, scandal_plan *plan, size_t size)
{
    delta(session, formats, size);
    uint64_t prefix;
    CHECK(scandal_plan_is_dense(plan) && scandal_plan_dense_prefix(plan, &prefix));
    CHECK(prefix == 4 && scandal_plan_positions(plan) == 4);
    scandal_column_facts facts;
    CHECK(scandal_plan_column_facts(plan, 0, &facts, &err));
    CHECK(facts.nulls_known && !facts.nulls && facts.min && facts.max);
    scandal_message_free(facts.min);
    scandal_message_free(facts.max);
    scandal_estimate *estimate = scandal_plan_estimate(plan, (scandal_bytes){0}, &err);
    CHECK(estimate && scandal_estimate_rows(estimate).rows == 4);
    scandal_cardinality distinct = scandal_estimate_distinct(estimate, 0, 2);
    CHECK(distinct.known && distinct.rows == 2);
    CHECK(!scandal_estimate_rejects_null(estimate, 1));
    scandal_estimate_free(estimate);

    static const char filter[] = "\x0a\x0evortex.compare\x12\x2c" AMOUNT GE_5000;
    estimate = scandal_plan_estimate(plan, BYTES(filter), &err);
    CHECK(estimate && scandal_estimate_rejects_null(estimate, 1));
    CHECK(!scandal_estimate_rejects_null(estimate, 0));
    scandal_estimate_free(estimate);
    CHECK(!scandal_plan_estimate(plan, BYTES(AMOUNT), NULL));

    scandal_message *dtype = scandal_plan_dtype(plan, &err);
    CHECK(dtype);
    scandal_numbered_object name = {.object.name = BYTES("orders.parquet")};
    scandal_plan *named = scandal_plan_with_objects(plan, &name, 1, &err);
    CHECK(named && scandal_plan_objects_len(named) == 1 && !scandal_plan_objects_len(plan));
    const scandal_plan *plans[] = {named, named};
    scandal_plan *concat = scandal_plan_concat(session, scandal_message_bytes(dtype), plans, 2, &err);
    CHECK(concat && scandal_plan_positions(concat) == 8);
    scandal_plan_free(concat);
    scandal_file *file = scandal_file_ready(named);
    const scandal_file *files[] = {file, file};
    scandal_plan *dir = scandal_directory_plan(session, scandal_message_bytes(dtype), files, 2, &err);
    scandal_file_free(file);
    scandal_message_free(dtype);
    CHECK(dir && scandal_plan_positions(dir) == 2 * SCANDAL_STRIDE);
    scandal_count counts[] = {scandal_plan_count(plan), scandal_plan_count(plan)};
    scandal_plan *counted = scandal_plan_with_counts(dir, counts, 2, &err);
    scandal_plan_free(dir);
    CHECK(counted && scandal_plan_count(counted).lower == 8);
    scandal_plan_free(counted);
    size_t indices[2];
    CHECK(scandal_directory_sample(2, indices) == 2 && indices[0] == 0 && indices[1] == 1);
    const scandal_file *slots[] = {NULL, NULL};
    scandal_bytes values[] = {BYTES("\x0a\x04" I64 "\x12\x02\x18\x02"),
                              BYTES("\x0a\x04" I64 "\x12\x02\x18\x04")};
    scandal_file_column part = {.name = BYTES("part"), .values = values};
    dir = scandal_directory_with_columns(plans, 2, slots, 2, &part, 1, SCANDAL_NAMES_EXACT, &err);
    CHECK(dir && scandal_plan_positions(dir) == 2 * SCANDAL_STRIDE);
    scandal_plan_free(dir);
    dir = scandal_directory_union(plans, 2, NULL, 0, SCANDAL_NAMES_ASCII_INSENSITIVE, &err);
    CHECK(dir && scandal_plan_count(dir).upper == 8);
    scandal_plan_free(dir);
    scandal_plan_free(named);
}
