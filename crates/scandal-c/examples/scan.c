#define _POSIX_C_SOURCE 200809L
#define _FILE_OFFSET_BITS 64
#include "scandal.h"
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static uint64_t now_ns(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        perror("clock_gettime");
        exit(EXIT_FAILURE);
    }
    return (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static int complete_read(FILE *file, scandal_handle *scan, scandal_event event) {
    uint8_t *data = event.length <= SIZE_MAX ? malloc(event.length) : NULL;
    size_t got = 0;
    if (data && fseeko(file, (off_t)event.offset, SEEK_SET) == 0)
        got = fread(data, 1, event.length, file);
    int status = scandal_complete(scan, now_ns(), data, got);
    free(data);
    return status;
}

static int count_batch(scandal_handle *scan, uint64_t rows, uint64_t *text_bytes) {
    scandal_view ids, text;
    if (scandal_column(scan, 0, &ids) || scandal_column(scan, 1, &text))
        return -1;
    if (ids.kind != 1 || rows > UINT64_MAX / sizeof(int64_t) ||
        ids.bytes != rows * sizeof(int64_t) || text.kind != 2 ||
        text.offsets[0] != 0)
        return -1;

    // Each string occupies [offsets[i], offsets[i + 1]), including empty strings.
    for (uint64_t i = 0; i < rows; ++i) {
        if (text.offsets[i + 1] < text.offsets[i])
            return -1;
    }
    if ((uint64_t)text.offsets[rows] != text.bytes ||
        text.bytes > UINT64_MAX - *text_bytes)
        return -1;
    *text_bytes += text.bytes;
    return 0;
}

static int drive(FILE *file, scandal_handle *scan, const char *id, const char *text) {
    if (scandal_project(scan, (const uint8_t *)id, strlen(id)) ||
        scandal_project(scan, (const uint8_t *)text, strlen(text)))
        return -1;

    scandal_counts seen = {0}, stats;
    uint64_t text_bytes = 0;
    for (;;) {
        scandal_event event;
        switch (scandal_step(scan, now_ns(), &event)) {
        case SCANDAL_MORE:
            break;
        case SCANDAL_READ:
            if (complete_read(file, scan, event))
                return -1;
            seen.reads++;
            seen.bytes += event.length;
            break;
        case SCANDAL_BATCH: {
            int status = count_batch(scan, event.length, &text_bytes);
            scandal_release(scan);
            if (status || event.length > UINT64_MAX / sizeof(int64_t) - seen.rows) {
                fprintf(stderr, "invalid integer/text batch or byte count overflow\n");
                return -1;
            }
            seen.batches++;
            seen.rows += event.length;
            break;
        }
        case SCANDAL_DONE:
            scandal_stats(scan, &stats);
            if (stats.rows != seen.rows || stats.batches != seen.batches ||
                stats.reads != seen.reads || stats.bytes != seen.bytes) {
                fprintf(stderr, "scan counters disagree with events\n");
                return -1;
            }
            printf("rows=%" PRIu64 " integer_bytes=%" PRIu64 " text_bytes=%" PRIu64
                   " read_bytes=%" PRIu64 "\n",
                   seen.rows, seen.rows * (uint64_t)sizeof(int64_t), text_bytes, seen.bytes);
            return 0;
        default: // ERROR or an event outside this plain scan.
            return -1;
        }
    }
}

int main(int argc, char **argv) {
    if (argc != 4) {
        fprintf(stderr, "usage: %s FILE INTEGER_COLUMN TEXT_COLUMN\n", argv[0]);
        return EXIT_FAILURE;
    }
    FILE *file = fopen(argv[1], "rb");
    if (!file) {
        perror(argv[1]);
        return EXIT_FAILURE;
    }
    off_t size = fseeko(file, 0, SEEK_END) == 0 ? ftello(file) : -1;
    if (size < 0) {
        perror("file size");
        fclose(file);
        return EXIT_FAILURE;
    }
    scandal_handle *scan = scandal_open((uint64_t)size);
    if (!scan) {
        fprintf(stderr, "cannot initialize scan\n");
        fclose(file);
        return EXIT_FAILURE;
    }
    int status = drive(file, scan, argv[2], argv[3]);
    if (status) {
        const char *error = scandal_error(scan);
        fprintf(stderr, "%s\n", error ? error : "scan failed");
    }
    scandal_close(scan);
    fclose(file);
    return status ? EXIT_FAILURE : EXIT_SUCCESS;
}
