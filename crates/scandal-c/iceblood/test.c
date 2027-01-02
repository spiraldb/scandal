// Run against an unmodified ClickBench Parquet or Vortex partition.
#include "local.c"
#include <assert.h>

static size_t live, allocations, ticks;
static uint64_t tick(void *ctx) { ticks++; return now(ctx); }
static void *tracked(void *ctx, size_t size, size_t align) {
    void *p = allocate(ctx, size, align);
    if (p) { allocations++; live += size; }
    return p;
}
static void untrack(void *ctx, void *p, size_t size, size_t align) {
    assert(live >= size);
    live -= size;
    release(ctx, p, size, align);
}

static int compare_positions(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static size_t mark_once(const uint64_t *positions, size_t count, int64_t place, unsigned *seen) {
    size_t i = 0;
    while (i < count && positions[i] != (uint64_t)place) ++i;
    assert(i < count && !(*seen & (1u << i)));
    *seen |= 1u << i;
    return i;
}

// Bind the real footer, then check that the host receives microseconds for EventTime.
static void check_schema(ib_session *session, const char *path) {
    local *h = ibsc_open(session, path, strlen(path));
    assert(h);
    uint8_t name[256];
    bool user = false, phrase = false, event = false;
    for (size_t i = 0;; ++i) {
        int32_t kind = ibsc_field((uintptr_t)h, i, name, sizeof(name));
        if (!kind) break;
        assert(kind > 0);
        if (!strcmp((char *)name, "UserID")) user = kind == 2;
        if (!strcmp((char *)name, "SearchPhrase")) phrase = kind == 3 || kind == 4;
        if (!strcmp((char *)name, "EventTime")) event = kind == 9;
    }
    assert(user && phrase && event);
    local *bound = h;
    ib_run *run = ibsc_run(session, 1 << 24);
    assert(run);
    h = ibsc_scan(bound, run, 1, 1);
    local *other = ibsc_scan(bound, run, 1, 1);
    assert(h && other && h->wake != other->wake && h->stats.reads == bound->stats.reads);
    assert(h->config.resources.memory == other->config.resources.memory);
    assert(!ibsc_request(other, 1) && ibsc_next(other, 1) == -3);
    assert(!other->stats.reads && ibsc_whole(other) == ibsc_whole(bound));
    assert(!ibsc_answer(other, 1));
    ibsc_cancel(other);
    // Hold the scheduler past the last seat, as a concurrent memory return
    // can do. Deliver its delayed callback after the C execution is gone.
    scandal_scan *retained = other->scan;
    other->scan = NULL;
    wake_state *late = other->wake;
    uint32_t generation = atomic_load(&h->wake->generation);
    ibsc_close(other);
    uint32_t before = atomic_load(&late->generation);
    wake_all(late);
    assert(atomic_load(&late->generation) == before + 1);
    assert(atomic_load(&h->wake->generation) == generation);
    scandal_scan_free(retained);
    ibsc_close(bound);
    assert(h && !ibsc_project(h, (const uint8_t *)"EventTime", 9, NULL, 0));
    int64_t n, value;
    while ((n = ibsc_next(h, 1)) == -2) {}
    assert(n == 1 && !ibsc_ints(h, 0, &value, 1));
    // ClickBench hits are from 2013.
    assert(value >= INT64_C(1356998400000000) && value < INT64_C(1388534400000000));
    ibsc_close(h);
    ibsc_run_free(run);
}

// Compare merged EventDate extrema with the units exported by a flat scan.
static void check_event_date(ib_session *session, const char *path) {
    const uint8_t name[] = "EventDate";
    local *h = ibsc_open(session, path, strlen(path));
    assert(h && !ibsc_project(h, name, sizeof(name) - 1, NULL, 0));
    int64_t values[127], smallest = INT64_MAX, largest = INT64_MIN, n;
    uint64_t rows = 0, words[2];
    while ((n = ibsc_next(h, 127)) != 0) {
        if (n == -2) continue;
        assert(n > 0 && !ibsc_ints(h, 0, values, 127));
        assert(!ibsc_valid(h, 0, words, 2));
        for (int64_t i = 0; i < n; ++i) {
            if (values[i] < smallest) smallest = values[i];
            if (values[i] > largest) largest = values[i];
        }
        rows += n;
    }
    ibsc_close(h);

    h = ibsc_open(session, path, strlen(path));
    assert(h && !ibsc_project(h, name, sizeof(name) - 1, NULL, 0));
    assert(!ibsc_measures(h, 0, 6) && !ibsc_request(h, 0));
    while ((n = ibsc_next(h, 127)) == -2) {}
    assert(n == -3 && !ibsc_answer(h, 1));
    while ((n = ibsc_next(h, 127)) == -2) {}
    int64_t high, min, max;
    uint64_t low, valid;
    assert(n == -4 && !ibsc_total(h, 0, &high, &low, &valid, &min, &max));
    assert(rows && valid == rows && ibsc_whole(h) == rows);
    assert(!high && !low && min == smallest && max == largest);
    ibsc_close(h);
}

typedef struct {
    local *handle;
    uint64_t count;
} count_worker;

static void *drain_count(void *arg) {
    count_worker *w = arg;
    int64_t n;
    while ((n = ibsc_next(w->handle, 127))) {
        if (n == -2) continue;
        assert(n == -4 && !w->count);
        w->count = ibsc_whole(w->handle);
    }
    ibsc_close(w->handle);
    return NULL;
}

static void check_shared_count(const char *path, uint64_t rows) {
    // Use the thread-safe session allocator, separate from the test counters.
    ib_session *s = ibsc_session(1 << 24);
    assert(s);
    local *bound = ibsc_open(s, path, strlen(path));
    ib_run *run = ibsc_run(s, 1 << 24);
    assert(run && bound && discover(bound));
    for (int cancel = 0; cancel <= 1; ++cancel) {
        local *h = ibsc_scan(bound, run, 1, 3);
        assert(h && ibsc_whole(bound) == rows);
        for (int i = 1; i < 3; ++i) assert(!ibsc_add(h, path, strlen(path)));
        assert(!ibsc_finish(h) && !ibsc_request(h, 1) && !ibsc_workers(h, 2));
        int64_t n;
        while ((n = ibsc_next(h, 127)) == -2) {}
        assert(n == -5 && !ibsc_whole(h));
        // The interior occurrence has not been read when admission opens.
        // Its exact count must still reach the single merged result.
        assert(h->listing->files[1] && h->listing->plans[0] && h->listing->plans[2]);
        count_worker leader = {.handle = h}, peer = {.handle = ibsc_join(h)};
        assert(peer.handle && !ibsc_join(h));
        if (cancel) {
            ibsc_cancel(h);
            ibsc_close(h);
            assert(!ibsc_next(peer.handle, 127));
            ibsc_close(peer.handle);
            continue;
        }
        pthread_t thread;
        assert(!pthread_create(&thread, NULL, drain_count, &peer));
        drain_count(&leader);
        assert(!pthread_join(thread, NULL));
        assert((!leader.count != !peer.count) && leader.count + peer.count == 3 * rows);
    }
    ibsc_close(bound);
    // A peer may see a stale bar after the leader tightens it.
    local *h = ibsc_scan(NULL, run, 1, 1);
    assert(h && !ibsc_add(h, path, strlen(path)) && !ibsc_finish(h));
    assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, NULL, 0));
    assert(!ibsc_workers(h, 2));
    assert(!ibsc_text_bound(h, 0, 0, 0, NULL, 0));
    int64_t n;
    while ((n = ibsc_next(h, 127)) == -2) {}
    assert(n == -5);
    local *peer = ibsc_join(h);
    assert(peer && ibsc_nonempty(peer, 0) < 0 && ibsc_first(peer, 1) < 0);
    assert(!ibsc_text_bound(h, 0, 0, 1, (const uint8_t *)"b", 1));
    assert(!ibsc_text_bound(peer, 0, 0, 1, (const uint8_t *)"ba", 2));
    assert(!ibsc_text_bound(peer, 0, 0, 1, (const uint8_t *)"a", 1));
    assert(h->bound_len == 1 && h->bound[0] == 'a');
    // An unexpected close must surface as a failure on every subsequent pull.
    ibsc_close(h);
    assert(ibsc_next(peer, 127) == -1 && ibsc_next(peer, 127) == -1);
    ibsc_close(peer);
    ibsc_run_free(run);
    ibsc_free(s);
}

int main(int argc, char **argv) {
    assert(argc == 2);
    const uint64_t bits[] = {UINT64_C(1) << 63, 5, 1};
    scandal_iceblood_view view = {.kind = 1, .offsets = bits};
    local slice = {.columns = 1, .row = 63, .n = 66, .views = &view};
    uint64_t words[2];
    assert(ibsc_valid(&slice, 0, words, 1) == -1);
    assert(ibsc_valid(&slice, 0, words, 2) == 1);
    assert(words[0] == 11 && words[1] == 2);
    int64_t widened[2];
    slice.n = 2;
    const int16_t signed_page[65] = {[63] = INT16_MIN, [64] = INT16_MAX};
    view.kind = IBSC_I16;
    view.values = (const uint8_t *)signed_page;
    assert(ibsc_ints(&slice, 0, widened, 1) == -1);
    assert(!ibsc_ints(&slice, 0, widened, 2));
    assert(widened[0] == INT16_MIN && widened[1] == INT16_MAX);
    const uint32_t unsigned_page[65] = {[63] = UINT32_MAX, [64] = 42};
    view.kind = IBSC_U32;
    view.values = (const uint8_t *)unsigned_page;
    assert(!ibsc_ints(&slice, 0, widened, 2));
    assert(widened[0] == UINT32_MAX && widened[1] == 42);
    slice.n = 3;
    assert(ibsc_valid(&slice, 0, words, 1) == 1 && words[0] == 3);
    const uint64_t offsets[] = {0, 1, 1, 1, 3, 13};
    view = (scandal_iceblood_view){.kind = 5, .values = (const uint8_t *)"xyz", .offsets = offsets};
    slice = (local){.columns = 1, .row = 1, .n = 3, .rows = 4, .views = &view};
    uint64_t text_ends[3];
    uint8_t data[2];
    assert(ibsc_valid(&slice, 0, words, 1) == 1 && words[0] == 6);
    assert(!ibsc_codes(&slice, 0) && ibsc_text(&slice, 0, text_ends, 3) == 2);
    assert(!text_ends[0] && !text_ends[1] && text_ends[2] == 2);
    assert(!ibsc_copy(&slice, 0, data, 2) && !memcmp(data, "yz", 2));
    ib_session *session = ibsc_session(1 << 24);
    assert(session);
    scandal_session_free(session->session);
    scandal_host_free(session->host);
    scandal_allocator allocator = {.allocate = tracked, .deallocate = untrack};
    session->session = scandal_session_new(&allocator, NULL);
    assert(init_host(session, tick));
    assert(session->session && session->host && !ibq_register(session->session));
    check_schema(session, argv[1]);
    check_event_date(session, argv[1]);
    local *h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_project(h, (const uint8_t *)"UserID", 6, NULL, 0));
    assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, NULL, 0));
    assert(!ibsc_place(h));
    int64_t values[127];
    uint64_t ends[127], rows = 0, flat_bytes = 0;
    int64_t n;
    // Keep the first three distinct phrases and their physical rows as an
    // independent reference for sparse reads and membership filtering.
    uint64_t positions[3];
    int64_t users[3];
    char *phrases[3];
    size_t found = 0;
    int64_t min, max, smallest = INT64_MAX, largest = INT64_MIN;
    __int128 expected = 0;
    while ((n = ibsc_next(h, 127)) != 0) {
        if (n == -2) continue;
        assert(n > 0);
        assert(!ibsc_ints(h, 0, values, 127));
        assert(!ibsc_whole(h)); // Mixed projections always use ordinary slices.
        for (int64_t i = 0; i < n; ++i) {
            expected += values[i];
            if (values[i] < smallest) smallest = values[i];
            if (values[i] > largest) largest = values[i];
        }
        int64_t bytes = ibsc_text(h, 1, ends, 127);
        assert(bytes >= 0 && ends[n-1] == (uint64_t)bytes);
        for (int j = 1; j < n; j++) assert(ends[j-1] <= ends[j]);
        if (found < 3) {
            int64_t places[127];
            assert(!ibsc_ints(h, 2, places, 127));
            uint8_t *data = malloc(bytes + 1);
            assert(data && !ibsc_copy(h, 1, data, bytes));
            for (int64_t i = 0; i < n && found < 3; ++i) {
                size_t start = i ? ends[i - 1] : 0, len = ends[i] - start;
                size_t j = 0;
                while (j < found && (strlen(phrases[j]) != len ||
                       memcmp(phrases[j], data + start, len))) ++j;
                if (j < found) continue;
                positions[found] = places[i];
                users[found] = values[i];
                phrases[found] = strndup((const char *)data + start, len);
                assert(phrases[found]);
                ++found;
            }
            free(data);
        }
        flat_bytes += bytes;
        rows += n;
    }
    uint64_t stats[4];
    ibsc_stats(h, stats, 4);
    assert(!n && stats[0] && stats[1] && stats[2] && rows && rows == stats[3]);
    ibsc_close(h);
    assert(found == 3);
    check_shared_count(argv[1], rows);

    // Filter and project the same source without requesting its raw bytes.
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    const uint8_t projection[] = "add bytes col 12:SearchPhrase int 1";
    const uint8_t filter[] = "ne col 12:SearchPhrase str 0:";
    assert(h && !ibsc_project(h, (const uint8_t *)"size", 4, projection, sizeof(projection) - 1));
    assert(!ibsc_filter(h, filter, sizeof(filter) - 1));
    uint64_t projected_bytes = 0;
    while ((n = ibsc_next(h, 127)) != 0) {
        if (n == -2) continue;
        assert(n > 0 && !ibsc_ints(h, 0, values, 127));
        assert(!ibsc_valid(h, 0, words, 2));
        for (int64_t i = 0; i < n; ++i) {
            assert(values[i] > 1);
            projected_bytes += values[i] - 1;
        }
    }
    ibsc_stats(h, stats, 4);
    assert(stats[3] && stats[3] < rows && projected_bytes == flat_bytes);
    ibsc_close(h);

    // Both tuples share the first key. The second distinguishes empty phrases
    // from nonempty ones. Each partial may independently emit either tuple.
    const uint8_t tag[] = "int 17";
    const uint8_t flag[] = "case eq col 12:SearchPhrase str 0: nullint int 23";
    for (int distinct = 0; distinct <= 1; ++distinct) {
        h = ibsc_open(session, argv[1], strlen(argv[1]));
        assert(h && ibsc_group(h, 0) < 0);
        assert(!ibsc_project(h, (const uint8_t *)"tag", 3, tag, sizeof(tag) - 1));
        assert(!ibsc_project(h, (const uint8_t *)"flag", 4, flag, sizeof(flag) - 1));
        assert(ibsc_group(h, 2) < 0);
        assert(!ibsc_group(h, distinct));
        assert(ibsc_measures(h, 0, 1) < 0);
        assert(ibsc_project(h, (const uint8_t *)"UserID", 6, NULL, 0) < 0);
        uint64_t empty_groups = 0, nonempty_groups = 0;
        while ((n = ibsc_next(h, 1)) != 0) {
            if (n == -2) continue;
            assert(n == 1 && !ibsc_valid(h, 0, words, 1));
            assert(!ibsc_ints(h, 0, values, 1) && values[0] == 17);
            int32_t missing = ibsc_valid(h, 1, words, 1);
            assert(missing >= 0);
            uint64_t weight = 1;
            assert(ibsc_weights(h, &weight, 0) < 0);
            if (distinct) assert(ibsc_weights(h, &weight, 1) < 0);
            else {
                int64_t sum = ibsc_weights(h, &weight, 1);
                assert(sum > 0 && (uint64_t)sum == weight);
            }
            if (missing) empty_groups += weight;
            else {
                assert(!ibsc_ints(h, 1, values, 1) && values[0] == 23);
                nonempty_groups += weight;
            }
        }
        assert(empty_groups && empty_groups <= rows - stats[3]);
        assert(nonempty_groups && nonempty_groups <= stats[3]);
        if (distinct) assert(empty_groups + nonempty_groups < rows);
        else assert(empty_groups == rows - stats[3] && nonempty_groups == stats[3]);
        ibsc_close(h);
    }

    // Totals retain host slot numbers when only a derived value is needed.
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    const uint8_t measure[] = "case eq col 12:SearchPhrase str 0: nullint bytes col 12:SearchPhrase";
    assert(h && !ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, (const uint8_t *)"skip", 4));
    assert(!ibsc_project(h, (const uint8_t *)"size", 4, measure, sizeof(measure) - 1));
    assert(!ibsc_request(h, 0));
    while ((n = ibsc_next(h, 127)) == -2) {}
    assert(n == -3 && !ibsc_answer(h, 1));
    while ((n = ibsc_next(h, 127)) == -2) {}
    int64_t hi;
    uint64_t lo, valid_rows;
    assert(n == -4 && !ibsc_total(h, 0, &hi, &lo, &valid_rows, &min, &max));
    assert(!hi && !lo && !valid_rows);
    assert(!ibsc_total(h, 1, &hi, &lo, &valid_rows, &min, &max));
    assert(!hi && lo == flat_bytes && valid_rows == stats[3]);
    ibsc_close(h);

    // Compare COUNT(*) with the filtered projection above. A declined offer
    // still yields filtered slices, as does an ineligible filtered sum.
    const uint64_t survivors = stats[3];
    const uint8_t empty[] = "eq col 12:SearchPhrase str 0:";
    // Every surviving row has a null flag, but still contributes to COUNT(*)
    // and the sum of projected phrase lengths plus one.
    const uint8_t nullable[] = "case ne col 12:SearchPhrase str 0: nullint int 1";
    for (int none = 0; none <= 1; ++none) {
        h = ibsc_open(session, argv[1], strlen(argv[1]));
        assert(h && !ibsc_project(h, (const uint8_t *)"flag", 4, nullable, sizeof(nullable) - 1));
        assert(!ibsc_measures(h, 0, none ? 0 : 6));
        assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, (const uint8_t *)"skip", 4));
        assert(!ibsc_project(h, (const uint8_t *)"size", 4, projection, sizeof(projection) - 1));
        assert(!ibsc_filter(h, filter, sizeof(filter) - 1));
        if (none) assert(!ibsc_filter(h, empty, sizeof(empty) - 1));
        assert(!ibsc_request(h, 0));
        while ((n = ibsc_next(h, 127)) == -2) {}
        assert(n == -3 && ibsc_whole(h) == rows && !ibsc_answer(h, 1));
        while ((n = ibsc_next(h, 127)) == -2) {}
        assert(n == (none ? 0 : -4) && ibsc_whole(h) == (none ? 0 : survivors));
        for (size_t i = 0; i < 2; ++i) {
            assert(!ibsc_total(h, i, &hi, &lo, &valid_rows, &min, &max));
            assert(!hi && !lo && !valid_rows && !min && !max);
        }
        assert(!ibsc_total(h, 2, &hi, &lo, &valid_rows, &min, &max));
        assert(!hi && lo == (none ? 0 : flat_bytes + survivors));
        assert(valid_rows == (none ? 0 : survivors));
        assert(!ibsc_next(h, 127) && !h->stats.rows);
        ibsc_close(h);
    }

    enum { BARE_COUNT, NO_INPUT, PHRASE_INPUT, NO_MATCH, DECLINE, TEXT_SUM };
    for (int mode = BARE_COUNT; mode <= TEXT_SUM; ++mode) {
        h = ibsc_open(session, argv[1], strlen(argv[1]));
        assert(h);
        if (mode == DECLINE)
            assert(!ibsc_project(h, (const uint8_t *)"size", 4, projection, sizeof(projection) - 1));
        else if (mode == PHRASE_INPUT || mode == TEXT_SUM)
            assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, NULL, 0));
        else if (mode != NO_INPUT && mode != BARE_COUNT)
            assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, (const uint8_t *)"skip", 4));
        if (mode == PHRASE_INPUT)
            assert(!ibsc_nonempty(h, 0));
        else if (mode != BARE_COUNT)
            assert(!ibsc_filter(h, filter, sizeof(filter) - 1));
        if (mode == NO_MATCH) assert(!ibsc_filter(h, empty, sizeof(empty) - 1));
        assert(!ibsc_request(h, mode != TEXT_SUM));
        while ((n = ibsc_next(h, 127)) == -2) {}
        if (mode != TEXT_SUM) {
            assert(n == -3 && ibsc_whole(h) == rows);
            assert(!ibsc_answer(h, mode != DECLINE));
            while ((n = ibsc_next(h, 127)) == -2) {}
        }
        if (mode == DECLINE || mode == TEXT_SUM) {
            uint64_t emitted_rows = 0, emitted_bytes = 0;
            while (n) {
                if (n != -2) {
                    assert(n > 0 && !ibsc_whole(h));
                    if (mode == DECLINE) {
                        assert(!ibsc_ints(h, 0, values, 127));
                        for (int64_t i = 0; i < n; ++i) {
                            assert(values[i] > 1);
                            emitted_bytes += values[i] - 1;
                        }
                    }
                    emitted_rows += n;
                }
                n = ibsc_next(h, 127);
            }
            if (mode == DECLINE) assert(emitted_bytes == flat_bytes);
            assert(emitted_rows == survivors && !h->total_rows);
        } else {
            uint64_t expected_count = mode == BARE_COUNT ? rows : mode == NO_MATCH ? 0 : survivors;
            assert(n == (expected_count ? -4 : 0));
            assert(ibsc_whole(h) == expected_count && h->total_rows == expected_count);
            if (mode == PHRASE_INPUT) {
                assert(!ibsc_total(h, 0, &hi, &lo, &valid_rows, &min, &max));
                assert(!hi && !lo && !valid_rows);
            }
            assert(!ibsc_next(h, 127));
            ibsc_stats(h, stats, 4);
            assert(!stats[2] && !stats[3]);
        }
        ibsc_close(h);
    }
    uint64_t requested[3];
    memcpy(requested, positions, sizeof(requested));
    qsort(requested, 3, sizeof(*requested), compare_positions);
    assert(requested[0] < requested[1] && requested[1] < requested[2] && requested[2] < rows);
    // A place-only scan has no physical column to supply the row count.
    const uint64_t selected[] = {0, 1, rows / 2, rows - 2, rows - 1};
    const size_t count = sizeof(selected) / sizeof(selected[0]);
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_place(h));
    assert(!ibsc_only(h, selected, count));
    unsigned emitted = 0;
    while ((n = ibsc_next(h, 2)) != 0) {
        if (n == -2) continue;
        assert(n > 0 && n <= 2 && !ibsc_ints(h, 0, values, 2));
        for (int64_t i = 0; i < n; ++i)
            mark_once(selected, count, values[i], &emitted);
    }
    assert(emitted == (1u << count) - 1);
    ibsc_close(h);

    // FIRST counts survivors in physical order, across host slices.
    const uint64_t shuffled[] = {rows - 1, rows / 2, 1, rows - 2, 0};
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_place(h));
    assert(!ibsc_only(h, shuffled, count));
    assert(!ibsc_first(h, 3));
    size_t first = 0;
    while ((n = ibsc_next(h, 2)) != 0) {
        if (n == -2) continue;
        assert(n > 0 && n <= 2 && !ibsc_ints(h, 0, values, 2));
        for (int64_t i = 0; i < n; ++i) {
            assert(first < 3 && (uint64_t)values[i] == selected[first]);
            ++first;
        }
    }
    assert(first == 3);
    ibsc_close(h);

    // Read all three, then just the first and last by exact text, then none.
    for (int mode = 0; mode < 3; ++mode) {
        h = ibsc_open(session, argv[1], strlen(argv[1]));
        assert(h && !ibsc_project(h, (const uint8_t *)"UserID", 6, NULL, 0));
        assert(!ibsc_place(h));
        assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, NULL, 0));
        assert(!ibsc_only(h, requested, mode == 2 ? 0 : 3));
        if (mode == 1) {
            for (size_t i = 0; i < 3; i += 2)
                assert(!ibsc_member(h, 2, (const uint8_t *)phrases[i], strlen(phrases[i])));
        }
        unsigned seen = 0;
        while ((n = ibsc_next(h, 1)) != 0) {
            if (n == -2) continue;
            int64_t place, user;
            assert(n == 1 && !ibsc_ints(h, 1, &place, 1));
            size_t i = mark_once(positions, 3, place, &seen);
            assert(!ibsc_ints(h, 0, &user, 1) && user == users[i]);
            assert(ibsc_text(h, 2, ends, 1) == (int64_t)strlen(phrases[i]));
        }
        assert(seen == (mode == 0 ? 7u : mode == 1 ? 5u : 0u));
        ibsc_close(h);
    }
    // Each selected phrase is unique. Match the full tuple in any partial order.
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_project(h, (const uint8_t *)"UserID", 6, NULL, 0));
    assert(!ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, NULL, 0));
    assert(!ibsc_only(h, requested, 3) && !ibsc_group(h, 0));
    unsigned matched = 0;
    while ((n = ibsc_next(h, 1)) != 0) {
        if (n == -2) continue;
        uint64_t weight;
        assert(n == 1 && ibsc_weights(h, &weight, 1) == 1 && weight == 1);
        assert(!ibsc_ints(h, 0, values, 1));
        int64_t len = ibsc_text(h, 1, ends, 1);
        assert(len >= 0);
        uint8_t *data = malloc(len + 1);
        assert(data && !ibsc_copy(h, 1, data, len));
        size_t i = 0;
        while (i < 3 && (strlen(phrases[i]) != (size_t)len || memcmp(data, phrases[i], len))) ++i;
        assert(i < 3 && values[0] == users[i] && !(matched & (1u << i)));
        matched |= 1u << i;
        free(data);
    }
    assert(matched == 7 && h->weighted_rows == 3);
    ibsc_close(h);
    for (size_t i = 0; i < 3; ++i) free(phrases[i]);

    // Map each entry to its byte length. Translation across short slices
    // must reconstruct the same total as the flat scan above.
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, NULL, 0));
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
                const uint64_t *offsets = h->views[0].offsets;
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

    // Merge weighted lengths across partials and single-row host slices.
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h && !ibsc_project(h, (const uint8_t *)"SearchPhrase", 12, NULL, 0));
    assert(!ibsc_group(h, 0));
    uint64_t weighted_bytes = 0;
    while ((n = ibsc_next(h, 1)) != 0) {
        if (n == -2) continue;
        assert(n == 1);
        uint64_t weight;
        assert(ibsc_weights(h, &weight, 1) > 0);
        int64_t len = ibsc_text(h, 0, ends, 1);
        assert(len >= 0);
        weighted_bytes += weight * len;
    }
    assert(h->weighted_rows == rows && weighted_bytes == flat_bytes);
    ibsc_close(h);

    // The offer uses the footer count. Declining or skipping the offer
    // preserves the original slices. Acceptance never exports a row.
    for (int mode = 0; mode < 4; ++mode) {
        h = ibsc_open(session, argv[1], strlen(argv[1]));
        assert(h && !ibsc_project(h, (const uint8_t *)"UserID", 6, NULL, 0));
        if (mode >= 2) assert(!ibsc_measures(h, 0, mode == 2 ? 7 : 6));
        if (mode) assert(!ibsc_request(h, 0));
        __int128 actual = 0;
        int offers = 0;
        while ((n = ibsc_next(h, 127)) != 0) {
            if (n == -2) continue;
            if (n == -3) {
                assert(ibsc_whole(h) == rows && !offers++);
                assert(ibsc_measures(h, 0, 0) < 0);
                assert(!ibsc_answer(h, mode >= 2));
            } else if (n == -4) {
                int64_t high;
                uint64_t low, valid;
                assert(mode >= 2 && !ibsc_total(h, 0, &high, &low, &valid, &min, &max) && valid == rows);
                assert(min == smallest && max == largest);
                actual += (__int128)high * ((__int128)1 << 64) + low;
            } else {
                assert(mode < 2 && n > 0 && !ibsc_ints(h, 0, values, 127));
                for (int64_t i = 0; i < n; ++i) actual += values[i];
            }
        }
        ibsc_stats(h, stats, 4);
        assert(offers == (mode != 0) && actual == (mode == 3 ? 0 : expected));
        assert(stats[3] == (mode >= 2 ? 0 : rows));
        assert(h->total_rows + stats[3] == rows);
        ibsc_close(h);
    }
    h = ibsc_open(session, argv[1], strlen(argv[1]));
    assert(h);
    ibsc_cancel(h);
    assert(ibsc_next(h, 1) < 0);
    ibsc_close(h);
    ibsc_free(session);
    assert(allocations && ticks && !live);
}
