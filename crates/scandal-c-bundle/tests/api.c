#include "api.h"
#include <sys/stat.h>

/* The fixture contains amounts 1000, 5000, 6000, 8000. */
static const char predicate[] =
    "\x0a\x19vortex.dynamic_expression\x12\x2c" AMOUNT "\x1a\x04\x00\x00\x00\x00";
static const char cutoff[] =
    "\x0a\x0evortex.compare\x12\x27" FIELD "\x1a\x03\x0a\x01" "0" GE_5000; /* input 0 >= 5000 */
static const char projection[] =
    "\x0a\x0bvortex.pack\x12\x2c" AMOUNT "\x1a\x08\x0a\x06" "amount";

scandal_error *err;
static scandal_session *session;
static scandal_config config;

static uint64_t tick(void *context)
{
    return ++*(uint64_t *)context;
}

static void failed(void)
{
    CHECK(err && *scandal_error_message(err));
    scandal_error_free(err);
    err = NULL;
}

static void fetch(FILE *file, scandal_read *read)
{
    scandal_span span = scandal_read_span(read);
    CHECK(!span.object && span.len);
    uint8_t *bytes = malloc(span.len);
    CHECK(bytes && !fseek(file, span.offset, SEEK_SET));
    CHECK(fread(bytes, 1, span.len, file) == span.len);
    scandal_buffer data = {.data = bytes, .len = span.len};
    scandal_read_complete(read, NULL, &data);
    free(bytes);
}

static scandal_plan *open_file(FILE *stream, scandal_format *format, scandal_bytes path,
                               uint64_t size)
{
    scandal_lookup *check = scandal_format_check(format, path, session, &err);
    CHECK(check && scandal_lookup_question(check) == SCANDAL_READY);
    scandal_lookup_free(check);
    scandal_span first = scandal_span_first(0, size, 1, config.resources.link);
    CHECK(first.len >= scandal_span_trailer(0, size).len);
    scandal_file *file = scandal_format_open(format, session, first, &err);
    CHECK(file);

    scandal_load *failed_load = scandal_load_new(file, NULL, &err);
    CHECK(failed_load && scandal_load_step(failed_load, &err) == SCANDAL_IDLE);
    scandal_read *read = scandal_load_next_read(failed_load);
    CHECK(read);
    scandal_read_free(read);
    CHECK(scandal_load_step(failed_load, &err) == SCANDAL_IDLE);
    read = scandal_load_next_read(failed_load);
    CHECK(read);
    scandal_read_fail(read, NULL, BYTES("I/O failure"));
    CHECK(scandal_load_step(failed_load, &err) == SCANDAL_ERROR);
    failed();
    scandal_load_free(failed_load);

    scandal_object object = {.name = path};
    scandal_resources resources = config.resources;
    resources.objects = &object;
    resources.objects_len = 1;
    scandal_load *load = scandal_load_new(file, &resources, &err);
    scandal_file_free(file);
    CHECK(load);
    while (scandal_load_step(load, &err) == SCANDAL_IDLE) {
        while ((read = scandal_load_next_read(load))) {
            scandal_object binding;
            CHECK(scandal_read_object(read, &binding) && binding.name.len == path.len);
            fetch(stream, read);
        }
    }
    CHECK(!err);
    config.resources.link = scandal_load_link(load);
    scandal_plan *plan = scandal_load_finish(load, &err);
    CHECK(plan);
    return plan;
}

static uint64_t value(struct ArrowArray *array, size_t column, size_t i)
{
    struct ArrowArray *field = array->children[column];
    uint64_t result;
    memcpy(&result, (const uint8_t *)field->buffers[1] + (field->offset + i) * sizeof(result),
           sizeof(result));
    return result;
}

/* Return the bag of input positions. Each position has one byte for its count. */
static uint64_t run(FILE *file, scandal_plan *plan, scandal_query query, scandal_merger *merger)
{
    scandal_message *dtype = scandal_query_dtype(plan, &query, &err);
    struct ArrowSchema schema;
    CHECK(dtype && scandal_arrow_schema(session, scandal_message_bytes(dtype), &schema, &err));
    scandal_message_free(dtype);
    scandal_scan *scan = scandal_scan_open(plan, &query, &config, &err);
    CHECK(scan);
    scandal_worker *worker = scandal_scan_worker(scan, &err);
    CHECK(worker && scandal_worker_seat(worker) == 0);
    CHECK(!scandal_scan_worker(scan, &err));
    failed();
    uint64_t bag = 0;
    for (;;) {
        scandal_batch *batch = NULL;
        scandal_progress step = scandal_worker_step(worker, &batch, &err);
        CHECK(step != SCANDAL_ERROR);
        if (step == SCANDAL_DONE) break;
        CHECK(scandal_scan_more_reads(scan) <= config.reads);
        scandal_read *read;
        while ((read = scandal_scan_next_read(scan))) fetch(file, read);
        if (step != SCANDAL_OUTPUT) continue;
        scandal_worker_handoff(worker, NULL);
        scandal_message *actual = scandal_batch_dtype(batch, &err);
        CHECK(actual);
        scandal_message_free(actual);
        scandal_batch_info info = scandal_batch_get_info(batch);
        if (merger) {
            uint64_t position = 42;
            CHECK(!scandal_batch_positions(batch, &position, 1, &err) && position == 42);
            failed();
            CHECK(scandal_merger_merge(merger, batch, &err));
            scandal_batch_free(batch);
        } else {
            uint64_t positions[8];
            CHECK(info.rows <= 8 && scandal_batch_positions(batch, positions, 8, &err));
            struct ArrowArray array;
            CHECK(scandal_arrow_export(batch, &schema, NULL, &array, &err));
            CHECK((uint64_t)array.length == info.rows);
            const uint64_t amounts[] = {1000, 5000, 6000, 8000};
            for (size_t i = 0; i < info.rows; ++i) {
                CHECK(positions[i] < 4 && value(&array, 0, i) == amounts[positions[i]]);
                bag += UINT64_C(1) << (8 * positions[i]);
            }
            array.release(&array);
        }
    }
    schema.release(&schema);
    scandal_stats *stats = scandal_scan_stats(scan);
    scandal_worker_free(worker);
    scandal_scan_free(scan);
    CHECK(stats && scandal_stats_len(stats));
    for (size_t i = 0; i < scandal_stats_len(stats); ++i)
        CHECK(scandal_stats_get(stats, i).name.len);
    scandal_stats_free(stats);
    return bag;
}

static void aggregate(FILE *file, scandal_plan *plan)
{
    scandal_agg_request measures[] = {
        {.input = {0}},
        {.input = BYTES(AMOUNT), .function = BYTES("\x0a\x13scandal.integer_sum\x12\x01\x00")},
    };
    scandal_query query = {.emit = {.kind = SCANDAL_AGGREGATE, .measures = measures,
                                    .measures_len = 1}};
    scandal_batch *partial;
    CHECK(scandal_query_metadata_partial(plan, &query, &partial, &err) && partial);
    scandal_batch_free(partial);
    query.emit.measures_len = 2;
    scandal_measure_info info;
    CHECK(scandal_query_measure(plan, &query, 1, &info, &err));
    CHECK(info.permits_reordered && !info.floating_sum);
    scandal_message_free(info.partial_dtype);
    scandal_message_free(info.final_dtype);
    scandal_merger *merger = scandal_merger_new(plan, &query, &err);
    CHECK(merger);
    run(file, plan, query, merger);
    scandal_batch *final = scandal_merger_finish(merger, &err);
    CHECK(final);
    struct ArrowArray result;
    CHECK(scandal_arrow_export(final, NULL, NULL, &result, &err));
    CHECK(result.length == 1 && value(&result, 0, 0) == 4 && value(&result, 1, 0) == 20000);
    result.release(&result);
    scandal_merger_free(scandal_merger_new(plan, &query, &err));
    CHECK(!err);
}

static void queries(FILE *file, scandal_plan *plan)
{
    scandal_bytes amount = BYTES(AMOUNT);
    bool supported;
    CHECK(scandal_order_key_supported(plan, amount, &supported, &err) && supported);
    scandal_order_key key = {.expr = amount, .descending = true};
    scandal_top_n top = {.keys = &key, .keys_len = 1, .limit = 1, .complete = true};
    scandal_query query = {.emit.projection = BYTES(projection),
                           .wanted = {.kind = SCANDAL_TOP_N, .top_n = &top}};
    CHECK(run(file, plan, query, NULL) & 0x01000000);
    scandal_bytes path = BYTES("tags");
    scandal_unnest unnest = {.list_path = &path, .list_path_len = 1,
                              .projection = BYTES(projection)};
    scandal_query expand = {.emit = {.kind = SCANDAL_UNNEST, .unnest = &unnest}};
    CHECK(run(file, plan, expand, NULL) == 0x01000002);
    unnest.null_handling = SCANDAL_PRESERVE_NULLS_AND_EMPTY;
    CHECK(run(file, plan, expand, NULL) == 0x01010102);

    scandal_bytes input = BYTES(I64);
    scandal_dynamic *dynamic = scandal_dynamic_new(session, &input, 1, &err);
    CHECK(dynamic && scandal_dynamic_set(dynamic, BYTES(cutoff), NULL, 0, &err));
    const scandal_dynamic *sources[] = {dynamic};
    static const char recursive[] =
        "\x0a\x19vortex.dynamic_expression\x12\x27" FIELD "\x1a\x03\x0a\x01" "0"
        "\x1a\x04\x00\x00\x00\x00";
    CHECK(!scandal_dynamic_set(dynamic, BYTES(recursive), sources, 1, &err));
    failed();
    query.wanted = (scandal_wanted){0};
    query.filter = BYTES(predicate);
    query.dynamics = sources;
    query.dynamics_len = 1;
    CHECK(run(file, plan, query, NULL) == 0x01010100);
    scandal_range intervals[] = {{2, 4}, {1, 3}};
    scandal_rows selected = {.ranges = intervals, .len = 2};
    query.rows = &selected;
    query.ordered = true;
    query.wanted = (scandal_wanted){.kind = SCANDAL_FIRST, .first = 2};
    CHECK(run(file, plan, query, NULL) == 0x00010100);
    query.rows = NULL;
    query.ordered = false;
    scandal_dynamic_free(dynamic);

    scandal_dynamic *join = scandal_dynamic_join();
    scandal_join_keys *keys = scandal_join_keys_new(join, 2, 1024, &err);
    CHECK(keys && scandal_join_keys_needed(keys));
    scandal_join_keys_extend_i64(keys, (int64_t[]){5000}, 1);
    scandal_join_keys_extend_u64(keys, (uint64_t[]){6000}, 1);
    scandal_join_keys_finish(keys);
    sources[0] = join;
    scandal_bytes advice = BYTES(predicate);
    query.filter = (scandal_bytes){0};
    query.wanted = (scandal_wanted){.kind = SCANDAL_CANDIDATES, .advice = &advice, .advice_len = 1};
    CHECK((run(file, plan, query, NULL) & 0x00010100) == 0x00010100);
    scandal_dynamic_free(join);
    join = scandal_dynamic_join();
    keys = scandal_join_keys_new(join, 1, 0, &err);
    scandal_dynamic_free(join);
    CHECK(keys && !scandal_join_keys_needed(keys));
    scandal_join_keys_free(keys);

    query = (scandal_query){.emit.projection = BYTES(projection)};
    scandal_scan *scan = scandal_scan_open(plan, &query, &config, &err);
    CHECK(scan);
    scandal_worker *worker = scandal_scan_worker(scan, &err);
    CHECK(worker);
    scandal_scan_cancel(scan, BYTES("cancelled"));
    scandal_batch *empty = NULL;
    CHECK(scandal_worker_step(worker, &empty, &err) == SCANDAL_ERROR && !empty);
    failed();
    scandal_worker_free(worker);
    scandal_scan_free(scan);

    query.emit.kind = -1;
    CHECK(!scandal_query_dtype(plan, &query, &err));
    failed();
    struct ArrowSchema output;
    CHECK(!scandal_arrow_schema(session, BYTES("\xff"), &output, &err) && !output.release);
    failed();
}

int main(int argc, char **argv)
{
    CHECK(argc == 3);
    uint64_t ticks = 0;
    scandal_callbacks callbacks = {.context = &ticks, .clock = tick};
    scandal_host *host = scandal_host_new(&callbacks, &err);
    scandal_memory *memory = scandal_memory_new(1, NULL, &err);
    scandal_store *store = scandal_store_new(65536, 1);
    CHECK(host && memory && store);
    scandal_memory_resize(memory, 1 << 20);
    config.resources = (scandal_resources){.host = host, .memory = memory, .store = store};
    config.reads = 1;
    session = scandal_session_new(NULL, &err);
    scandal_formats *formats = scandal_formats_default();
    CHECK(session && formats);
    scandal_format *format = scandal_formats_named(formats, BYTES("Parquet"), &err);
    CHECK(format && scandal_format_trailer(format) && scandal_format_dense(format));
    CHECK(scandal_format_alignment(format) <= scandal_formats_max_alignment(formats));
    CHECK(scandal_format_name(format).len == 7);
    struct stat st;
    FILE *file = fopen(argv[1], "rb");
    CHECK(file && !stat(argv[1], &st));
    scandal_plan *plan = open_file(file, format, BYTES("orders.parquet"), st.st_size);
    scandal_format_free(format);
    catalog(session, formats, plan, st.st_size);
    aggregate(file, plan);
    queries(file, plan);
    scandal_plan_free(plan);
    fclose(file);

    format = scandal_formats_of(formats, BYTES("ordered.vortex"));
    file = fopen(argv[2], "rb");
    CHECK(format && file && !stat(argv[2], &st));
    plan = open_file(file, format, BYTES("ordered.vortex"), st.st_size);
    CHECK(scandal_plan_orders_len(plan));
    scandal_sort_key key;
    CHECK(scandal_plan_order(plan, 0, 0, &key) && !key.descending);
    scandal_plan_free(plan);
    fclose(file);
    scandal_format_free(format);
    scandal_formats_free(formats);
    scandal_session_free(session);
    scandal_store_free(store);
    scandal_memory_usage usage = scandal_memory_get_usage(memory);
    CHECK(usage.capacity == 1 << 20 && usage.peak && !usage.drawn && ticks > 0);
    scandal_memory_free(memory);
    scandal_host_free(host);
    CHECK(!err);
    return 0;
}
