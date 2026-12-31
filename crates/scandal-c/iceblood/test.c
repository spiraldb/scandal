// Run against an unmodified ClickBench Parquet partition.
#include "local.c"
#include <assert.h>

static size_t live, allocations, ticks;
static uint64_t tick(void) { ticks++; return now(); }
static void *tracked(size_t size, size_t align) {
    void *p = allocate(size, align);
    if (p) { allocations++; live += size; }
    return p;
}
static void untrack(void *p, size_t size, size_t align) {
    assert(live >= size);
    live -= size;
    release(p, size, align);
}

int main(int argc, char **argv) {
    assert(argc == 2);
    scandal_session *session = scandal_session_new(1 << 24, tick, tracked, untrack);
    assert(session);
    local *h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_project(h, (const uint8_t *)"UserID", 6));
    assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12));
    int64_t values[127];
    uint64_t ends[127], rows = 0, flat_bytes = 0;
    int64_t n;
    __int128 expected = 0;
    while ((n = ibsc_next(h, 127)) != 0) {
        if (n == -2) continue;
        assert(n > 0);
        assert(!ibsc_ints(h, 0, values, 127));
        assert(!ibsc_whole(h)); // Mixed projections always use ordinary slices.
        for (int64_t i = 0; i < n; ++i) expected += values[i];
        int64_t bytes = ibsc_text(h, 1, ends, 127);
        assert(bytes >= 0 && ends[n-1] == (uint64_t)bytes);
        for (int j = 1; j < n; j++) assert(ends[j-1] <= ends[j]);
        flat_bytes += bytes;
        rows += n;
    }
    scandal_counts stats;
    scandal_stats(h->scan, &stats);
    assert(!n && stats.reads && stats.bytes && stats.batches && rows && rows == stats.rows);
    ibsc_close(h);
    // Map each entry to its byte length. Translation across short slices
    // must reconstruct the same total as the flat scan above.
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_project(h, (const uint8_t *)"SearchPhrase", 12));
    assert(!ibsc_dictionaries(h));
    uint32_t *lengths = NULL, ids[127];
    uint64_t translated = 0, seen = 0, encoded = 0;
    while ((n = ibsc_next(h, 127)) != 0) {
        if (n == -2) continue;
        assert(n > 0);
        int64_t entries = ibsc_codes(h, 0);
        assert(entries >= 0);
        if (entries) {
            if (!lengths) {
                const int32_t *offsets = h->views[0].offsets;
                lengths = malloc(entries * sizeof(*lengths));
                assert(lengths);
                for (int64_t i = 0; i < entries; ++i)
                    lengths[i] = offsets[i + 1] - offsets[i];
            }
            assert(ibsc_translate(h, 0, lengths, entries, ids, n - 1) < 0);
            assert(!ibsc_translate(h, 0, lengths, entries, ids, n));
            for (int64_t i = 0; i < n; ++i) translated += ids[i];
            encoded += n;
            if (ibsc_last(h)) { free(lengths); lengths = NULL; }
        } else {
            int64_t bytes = ibsc_text(h, 0, ends, 127);
            assert(bytes >= 0);
            translated += bytes;
        }
        seen += n;
    }
    assert(!lengths && seen == rows && translated == flat_bytes);
    assert(encoded && encoded == h->dictionary_rows);
    ibsc_close(h);

    // A histogram consumes the whole batch even with a one-row host slice.
    // Check the weighted lengths against flat output, including mixed encodings.
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_project(h, (const uint8_t *)"SearchPhrase", 12));
    assert(!ibsc_dictionaries(h));
    uint64_t weighted_bytes = 0, weighted_rows = 0;
    while ((n = ibsc_next(h, 1)) != 0) {
        if (n == -2) continue;
        assert(n == 1);
        int64_t entries = ibsc_codes(h, 0);
        assert(entries >= 0);
        if (!entries) {
            int64_t bytes = ibsc_text(h, 0, ends, 1);
            assert(bytes >= 0);
            weighted_bytes += bytes;
            weighted_rows++;
            continue;
        }
        uint64_t *counts = malloc(entries * sizeof(*counts));
        assert(counts);
        memset(counts, 0xff, entries * sizeof(*counts));
        int64_t consumed = ibsc_weights(h, counts, entries);
        assert(consumed > 0 && ibsc_last(h));
        const int32_t *offsets = h->views[0].offsets;
        uint64_t sum = 0;
        for (int64_t j = 0; j < entries; j++) {
            sum += counts[j];
            weighted_bytes += counts[j] * (offsets[j + 1] - offsets[j]);
        }
        assert(sum == (uint64_t)consumed);
        weighted_rows += sum;
        free(counts);
    }
    assert(weighted_rows == rows && weighted_bytes == flat_bytes && h->weighted_rows == encoded);
    ibsc_close(h);

    // The offer uses the footer count. Declining or skipping the offer
    // preserves the original slices. Acceptance never exports a row.
    for (int mode = 0; mode < 3; ++mode) {
        h = ibsc_open(session, argv[1], strlen(argv[1]));
        assert(h && !ibsc_project(h, (const uint8_t *)"UserID", 6));
        if (mode) assert(!ibsc_request(h));
        __int128 actual = 0;
        int offers = 0;
        while ((n = ibsc_next(h, 127)) != 0) {
            if (n == -2) continue;
            if (n == -3) {
                assert(ibsc_whole(h) == rows && !offers++);
                assert(!ibsc_answer(h, mode == 2));
            } else if (n == -4) {
                int64_t high;
                uint64_t low;
                assert(mode == 2 && !ibsc_sum(h, 0, &high, &low));
                actual += (__int128)high * ((__int128)1 << 64) + low;
            } else {
                assert(mode != 2 && n > 0 && !ibsc_ints(h, 0, values, 127));
                for (int64_t i = 0; i < n; ++i) actual += values[i];
            }
        }
        scandal_stats(h->scan, &stats);
        assert(offers == (mode != 0) && actual == expected);
        assert(stats.rows == (mode == 2 ? 0 : rows));
        assert(h->total_rows + stats.rows == rows);
        ibsc_close(h);
    }
    ibsc_free(session);
    assert(allocations && ticks && !live);

    scandal_handle *scan = scandal_open(1000);
    scandal_event e;
    assert(scan && scandal_step(scan, now(), &e) == SCANDAL_READ);
    assert(scandal_complete(scan, now(), NULL, 0) == SCANDAL_ERROR);
    assert(scandal_error(scan) && scandal_step(scan, now(), &e) == SCANDAL_ERROR);
    scandal_close(scan);

    scan = scandal_open(1000);
    assert(scan && scandal_step(scan, now(), &e) == SCANDAL_READ);
    scandal_cancel(scan);
    assert(scandal_error(scan) && scandal_step(scan, now(), &e) == SCANDAL_ERROR);
    scandal_close(scan);
}
