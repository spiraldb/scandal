/* Run with the tutorial's orders.parquet. Keep the file unchanged during the scan. */
#define _POSIX_C_SOURCE 200809L
#include "scandal_formats.h"
#include "scandal_table.h"
#include "scandal_arrow.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

/* Pre-encoded Vortex protobufs keep the example independent of a protobuf library.
 * SELECT customer, amount WHERE customer > 0 AND dynamic[0](amount).
 * The dynamic predicate starts true and tightens to input "0" >= 5000. */
#define BYTES(s) ((scandal_bytes){(const uint8_t *)(s), sizeof(s) - 1})
#define I64 "\x1a\x02\x08\x07"
#define FIELD "\x0a\x0fvortex.get_item\x12\x0f\x0a\x0bvortex.root\x1a\x00"
#define CUSTOMER FIELD "\x1a\x0a\x0a\x08" "customer"
#define AMOUNT FIELD "\x1a\x08\x0a\x06" "amount"
static const char projection[] =
    "\x0a\x0bvortex.pack\x12\x2e" CUSTOMER "\x12\x2c" AMOUNT
    "\x1a\x12\x0a\x08" "customer" "\x0a\x06" "amount";
static const char filter[] =
    "\x0a\x0evortex.boolean\x12\x64"
    "\x0a\x0evortex.compare\x12\x2e" CUSTOMER
    "\x12\x1e\x0a\x0evortex.literal\x1a\x0c\x0a\x0a\x0a\x04" I64
    "\x12\x02\x18\x00\x1a\x02\x08\x02"
    "\x12\x4f\x0a\x19vortex.dynamic_expression\x12\x2c" AMOUNT
    "\x1a\x04\x00\x00\x00\x00\x1a\x00";
static const char cutoff[] =
    "\x0a\x0evortex.compare\x12\x27" FIELD "\x1a\x03\x0a\x01" "0"
    "\x12\x1f\x0a\x0evortex.literal\x1a\x0d\x0a\x0b\x0a\x04" I64
    "\x12\x03\x18\x90\x4e\x1a\x02\x08\x03";

static uint64_t now_ns(void *unused)
{
    struct timespec t;
    (void)unused;
    if (clock_gettime(CLOCK_MONOTONIC, &t) != 0) abort();
    return (uint64_t)t.tv_sec * UINT64_C(1000000000) + (uint64_t)t.tv_nsec;
}

/* A single file has object number zero. End each read before pulling the next. */
static void fetch(int fd, scandal_read *r)
{
    scandal_span s = scandal_read_span(r);
    uint8_t *p = malloc(s.len ? s.len : 1);
    if (!p) {
        scandal_read_fail(r, NULL, BYTES("out of memory"));
        return;
    }
    uint64_t sent = now_ns(NULL);
    for (size_t i = 0; i < s.len; ) {
        ssize_t n = pread(fd, p + i, s.len - i, (off_t)(s.offset + i));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) {
            free(p);
            scandal_read_fail(r, &sent, BYTES("failed to read requested file range"));
            return;
        }
        i += (size_t)n;
    }
    scandal_buffer data = {.data = p, .len = s.len};
    scandal_read_complete(r, &sent, &data); /* Copy into session storage. */
    free(p);
}

#define CHECK(call) do { if (!(call)) goto cleanup; } while (0)

int main(int argc, char **argv)
{
    const char *path = argc > 1 ? argv[1] : "orders.parquet";
    int fd = open(path, O_RDONLY);
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0) {
        perror(path);
        if (fd >= 0) close(fd);
        return EXIT_FAILURE;
    }

    int result = EXIT_FAILURE;
    scandal_error *err = NULL;
    scandal_callbacks callbacks = {.clock = now_ns};
    scandal_config config = {0};
    scandal_query query = {0};
    scandal_bytes input = BYTES(I64);
    scandal_formats *formats = scandal_formats_default();
    scandal_session *session = NULL;
    scandal_host *host = NULL;
    scandal_format *format = NULL;
    scandal_lookup *check = NULL;
    scandal_file *file = NULL;
    scandal_load *load = NULL;
    scandal_plan *plan = NULL;
    scandal_dynamic *dynamic = NULL;
    scandal_message *dtype = NULL;
    struct ArrowSchema schema = {0};
    scandal_scan *scan = NULL;
    scandal_worker *worker = NULL;
    scandal_read *r;

    CHECK((session = scandal_session_new(NULL, &err)));
    CHECK((host = scandal_host_new(&callbacks, &err)));
    config.resources.host = host;
    CHECK((format = scandal_formats_named(formats, BYTES("parquet"), &err)));
    scandal_bytes name = {.data = (const uint8_t *)path, .len = strlen(path)};
    CHECK((check = scandal_format_check(format, name, session, &err)));
    CHECK(scandal_lookup_question(check) == SCANDAL_READY);
    scandal_span first = scandal_span_first(0, st.st_size, 1, config.resources.link);
    CHECK((file = scandal_format_open(format, session, first, &err)));
    CHECK((load = scandal_load_new(file, &config.resources, &err)));
    while (scandal_load_step(load, &err) == SCANDAL_IDLE) {
        while ((r = scandal_load_next_read(load))) fetch(fd, r);
    }
    if (err) goto cleanup;
    config.resources.link = scandal_load_link(load);
    plan = scandal_load_finish(load, &err);
    load = NULL;
    CHECK(plan);

    CHECK((dynamic = scandal_dynamic_new(session, &input, 1, &err)));
    const scandal_dynamic *sources[] = {dynamic};
    query.dynamics = sources;
    query.dynamics_len = 1;
    query.filter = BYTES(filter);
    query.emit.projection = BYTES(projection);
    CHECK((dtype = scandal_query_dtype(plan, &query, &err)));
    CHECK(scandal_arrow_schema(session, scandal_message_bytes(dtype), &schema, &err));
    CHECK((scan = scandal_scan_open(plan, &query, &config, &err)));
    CHECK((worker = scandal_scan_worker(scan, &err)));

    /* This worker also runs every read and has a private budget. It never sleeps. */
    bool tightened = false;
    for (;;) {
        scandal_batch *batch;
        scandal_progress step = scandal_worker_step(worker, &batch, &err);
        CHECK(step != SCANDAL_ERROR);
        if (step == SCANDAL_DONE) break;
        while ((r = scandal_scan_next_read(scan))) fetch(fd, r);
        if (step == SCANDAL_OUTPUT) {
            struct ArrowArray array;
            uint64_t start = now_ns(NULL);
            scandal_worker_handoff(worker, &start);
            CHECK(scandal_arrow_export(batch, &schema, NULL, &array, &err));
            printf("Arrow batch of %" PRId64 " rows\n", array.length);
            array.release(&array);
            if (!tightened) {
                CHECK(scandal_dynamic_set(dynamic, BYTES(cutoff), NULL, 0, &err));
                tightened = true;
            }
        }
    }
    scandal_stats *stats = scandal_scan_stats(scan);
    for (size_t i = 0; i < scandal_stats_len(stats); ++i) {
        scandal_metric m = scandal_stats_get(stats, i);
        printf("%.*s = %" PRIu64 "\n", (int)m.name.len, (const char *)m.name.data, m.value);
    }
    scandal_stats_free(stats);
    result = EXIT_SUCCESS;

cleanup:
    if (err) fprintf(stderr, "%s\n", scandal_error_message(err));
    scandal_error_free(err);
    scandal_worker_free(worker);
    scandal_scan_free(scan);
    if (schema.release) schema.release(&schema);
    scandal_message_free(dtype);
    scandal_dynamic_free(dynamic);
    scandal_plan_free(plan);
    scandal_load_free(load);
    scandal_file_free(file);
    scandal_lookup_free(check);
    scandal_format_free(format);
    scandal_host_free(host);
    scandal_session_free(session);
    scandal_formats_free(formats);
    close(fd);
    return result;
}
