// Private to local.c. Blood publishes the leader on -5 and withdraws it
// under the same scheduler lock used to call ibsc_join, before closing it.
// The last handle owns teardown, even if the leader finished earlier.
typedef struct team {
    local *leader;
    pthread_mutex_t lock;
    pthread_rwlock_t builder;
    _Atomic bool driving;
    _Atomic int stopped; // 0 running, 1 intentional cancellation, -1 failure.
    bool sealed;
    size_t live, running;
    counts stats;
    uint64_t dictionaries, dictionary_rows, dictionary_entries, dictionary_bytes;
    uint64_t weighted_rows, total_rows;
} team;

int32_t ibsc_workers(local *h, uint64_t n) {
    if (!n || h->scan || h->team || h->cancelled || h->failed) return -1;
    if (n == 1 || h->ordered) return 0;
    team *t = calloc(1, sizeof(*t));
    if (!t) return -1;
    if (pthread_mutex_init(&t->lock, NULL)) {
        free(t);
        return -1;
    }
    if (pthread_rwlock_init(&t->builder, NULL)) {
        pthread_mutex_destroy(&t->lock);
        free(t);
        return -1;
    }
    t->leader = h;
    t->live = t->running = 1;
    h->team = t;
    h->config.workers = n;
    return 0;
}

local *ibsc_join(local *leader) {
    team *t = leader->team;
    if (!t || !leader->scan) return NULL;
    pthread_mutex_lock(&t->lock);
    local *h = NULL;
    if (t->sealed || atomic_load(&t->stopped) || t->live >= leader->config.workers) goto out;
    h = calloc(1, sizeof(*h));
    if (!h) goto out;
    h->worker = scandal_scan_worker(leader->scan, &h->error);
    if (!h->worker) {
        scandal_error_free(h->error);
        free(h);
        h = NULL;
        goto out;
    }
    h->team = t;
    h->scan = leader->scan;
    h->wake = leader->wake;
    h->config = leader->config;
    h->fd = leader->fd;
    h->size = leader->size;
    h->listing = leader->listing;
    h->alignment = leader->alignment;
#ifdef IBSC_S3
    h->remote = leader->remote;
#endif
    h->name = leader->name;
    h->builder = leader->builder;
    h->mode = leader->mode;
    h->columns = leader->columns;
    h->place_slot = leader->place_slot;
    h->dictionaries_enabled = leader->dictionaries_enabled;
    h->text_order = leader->text_order;
    ++leader->joined_workers;
    ++t->live;
    ++t->running;
out:
    pthread_mutex_unlock(&t->lock);
    return h;
}

// DONE is per seat. Seal admission before counting down so the final
// partial cannot race a new worker or an outstanding merge.
static bool last_worker(team *t) {
    if (!t) return true;
    pthread_mutex_lock(&t->lock);
    t->sealed = true;
    bool last = --t->running == 0 && !atomic_load(&t->stopped);
    pthread_mutex_unlock(&t->lock);
    return last;
}

static local *leave_team(local *h) {
    team *t = h->team;
    if (!t) return h;
    local *leader = t->leader;
    bool helper = h != leader;
    pthread_mutex_lock(&t->lock);
    t->stats.reads += h->stats.reads;
    t->stats.bytes += h->stats.bytes;
    t->stats.batches += h->stats.batches;
    t->stats.rows += h->stats.rows;
    t->dictionaries += h->dictionaries;
    t->dictionary_rows += h->dictionary_rows;
    t->dictionary_entries += h->dictionary_entries;
    t->dictionary_bytes += h->dictionary_bytes;
    t->weighted_rows += h->weighted_rows;
    t->total_rows += h->total_rows;
    // After dropping this reference, only the last caller may access the
    // leader or team. A departing helper still owns its private allocation.
    bool last = --t->live == 0;
    pthread_mutex_unlock(&t->lock);
    if (helper) free(h);
    if (!last) return NULL;
    leader->stats = t->stats;
    leader->dictionaries = t->dictionaries;
    leader->dictionary_rows = t->dictionary_rows;
    leader->dictionary_entries = t->dictionary_entries;
    leader->dictionary_bytes = t->dictionary_bytes;
    leader->weighted_rows = t->weighted_rows;
    leader->total_rows = t->total_rows;
    leader->done = !t->running && !atomic_load(&t->stopped);
    pthread_rwlock_destroy(&t->builder);
    pthread_mutex_destroy(&t->lock);
    free(t);
    leader->team = NULL;
    return leader;
}
