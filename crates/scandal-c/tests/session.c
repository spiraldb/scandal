#define _POSIX_C_SOURCE 200809L
#define _FILE_OFFSET_BITS 64
#include "scandal.h"
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "session.c:%d failed: %s\n", __LINE__, #expr); \
    exit(EXIT_FAILURE); \
} } while (0)

static atomic_size_t allocations, releases, live_bytes, clock_calls;

static uint64_t now_ns(void) {
    struct timespec ts;
    CHECK(clock_gettime(CLOCK_MONOTONIC, &ts) == 0);
    return (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static uint64_t host_clock(void) {
    clock_calls++;
    return now_ns();
}

static void *allocate(size_t size, size_t align) {
    void *ptr;
    CHECK(posix_memalign(&ptr, align < sizeof(void *) ? sizeof(void *) : align, size) == 0);
    allocations++;
    live_bytes += size;
    return ptr;
}

static void release(void *ptr, size_t size, size_t align) {
    CHECK((uintptr_t)ptr % align == 0);
    CHECK(atomic_fetch_sub(&live_bytes, size) >= size);
    releases++;
    free(ptr);
}

static int next_event(scandal_handle *scan, scandal_event *event) {
    int status;
    do {
        status = scandal_step(scan, now_ns(), event);
    } while (status == SCANDAL_MORE);
    return status;
}

static void fail_first_read(scandal_handle *scan, int cancel) {
    scandal_event event;
    CHECK(next_event(scan, &event) == SCANDAL_READ);
    CHECK(event.length > 0);
    if (cancel) {
        scandal_cancel(scan);
    } else {
        const uint8_t data = 0;
        CHECK(scandal_complete(scan, now_ns(), &data, 0) == SCANDAL_ERROR);
    }
    CHECK(scandal_error(scan) != NULL);
    scandal_counts stats;
    scandal_stats(scan, &stats);
    CHECK(!stats.reads && !stats.bytes && !stats.rows && !stats.batches);
    scandal_close(scan);
}

static void decline_totals(scandal_handle *scan, FILE *file) {
    CHECK(scandal_request_totals(scan) == 0);
    uint64_t offered = 0;
    scandal_counts seen = {0}, stats;
    for (;;) {
        scandal_event event;
        switch (next_event(scan, &event)) {
        case SCANDAL_READ: {
            CHECK(event.length <= SIZE_MAX);
            uint8_t *data = malloc(event.length);
            CHECK(data && fseeko(file, (off_t)event.offset, SEEK_SET) == 0);
            CHECK(fread(data, 1, event.length, file) == event.length);
            CHECK(scandal_complete(scan, now_ns(), data, event.length) == 0);
            free(data);
            seen.reads++;
            seen.bytes += event.length;
            break;
        }
        case SCANDAL_OFFER:
            CHECK(!offered && event.length > 0);
            offered = event.length;
            CHECK(scandal_answer_totals(scan, 0) == 0);
            break;
        case SCANDAL_BATCH: {
            scandal_view column;
            CHECK(offered && scandal_column(scan, 0, &column) == 0);
            CHECK(column.kind == 1 && column.bytes == event.length * sizeof(int64_t));
            CHECK(live_bytes >= column.bytes);
            seen.batches++;
            seen.rows += event.length;
            scandal_release(scan);
            break;
        }
        case SCANDAL_DONE:
            scandal_stats(scan, &stats);
            CHECK(offered && seen.rows == offered && seen.batches && seen.reads);
            CHECK(stats.rows == seen.rows && stats.batches == seen.batches);
            CHECK(stats.reads == seen.reads && stats.bytes == seen.bytes);
            return;
        default:
            fprintf(stderr, "%s\n", scandal_error(scan) ? scandal_error(scan) : "unexpected event");
            exit(EXIT_FAILURE);
        }
    }
}

int main(int argc, char **argv) {
    CHECK(argc == 3);
    FILE *file = fopen(argv[1], "rb");
    CHECK(file && fseeko(file, 0, SEEK_END) == 0);
    off_t size = ftello(file);
    CHECK(size > 0);
    scandal_session *session = scandal_session_new(SIZE_MAX, host_clock, allocate, release);
    CHECK(session);
    scandal_handle *scans[3];
    for (size_t i = 0; i < 3; ++i) {
        scans[i] = scandal_open_in(session, size);
        CHECK(scans[i]);
        CHECK(scandal_project(scans[i], (const uint8_t *)argv[2], strlen(argv[2])) == 0);
    }
    scandal_session_free(session);
    fail_first_read(scans[0], 1);
    fail_first_read(scans[1], 0);
    size_t prior_calls = clock_calls;
    size_t prior_allocations = allocations;
    decline_totals(scans[2], file);
    CHECK(clock_calls > prior_calls && allocations > prior_allocations);
    scandal_close(scans[2]);
    CHECK(allocations == releases && live_bytes == 0);
    CHECK(fclose(file) == 0);
    return 0;
}
