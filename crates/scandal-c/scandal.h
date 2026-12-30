#ifndef SCANDAL_H
#define SCANDAL_H
#include <stdint.h>
#include <stddef.h>
#ifdef __cplusplus
extern "C" {
#endif
/* One local Parquet object per handle. Serialize calls on each handle,
 * including cancellation. Pointers must be valid and non-null unless the
 * function allows NULL. A null read buffer reports failure. Both close and
 * session_free accept NULL.
 * Output records must be writable, aligned and non-overlapping. They may be
 * uninitialized. All times use the same monotonic clock in nanoseconds.
 * Constructors return NULL on recoverable initialization errors. Allocation
 * failure can terminate the process, including when alloc returns NULL. */
typedef struct scandal_handle scandal_handle;
/* Callbacks must be thread-safe, never unwind and remain callable until
 * both the session and its last handle have been destroyed. alloc(size, align)
 * returns aligned storage or NULL. release receives the original size and
 * alignment. The budget is a soft limit in bytes. Concurrent opens are safe.
 * Free the session once after all opens return. Handles retain its resources. */
typedef struct scandal_session scandal_session;
scandal_session *scandal_session_new(size_t budget, uint64_t (*clock_ns)(void),
    void *(*alloc)(size_t, size_t), void (*release)(void *, size_t, size_t));
void scandal_session_free(scandal_session *);
scandal_handle *scandal_open_in(const scandal_session *, uint64_t size);
typedef struct { uint64_t offset, length; } scandal_event;
typedef struct { uint64_t reads, bytes, batches, rows; } scandal_counts;
typedef struct {
    uint32_t kind; /* 1: native int64 (timestamps in us), 2: binary, 3: binary dictionary */
    const uint8_t *values;
    const int32_t *offsets; /* rows+1 byte offsets for binary, entries+1 for dictionary */
    uint64_t bytes;
} scandal_view;
enum { SCANDAL_ERROR=-1, SCANDAL_DONE, SCANDAL_MORE, SCANDAL_READ, SCANDAL_BATCH, SCANDAL_OFFER, SCANDAL_TOTAL };
scandal_handle *scandal_open(uint64_t size);
/* Add at least one exact UTF-8 name before stepping. Names are copied in order. */
int32_t scandal_project(scandal_handle *, const uint8_t *, size_t);
/* Before stepping, add a boolean vortex.expr.Expr protobuf. Expressions
 * bind to the file schema, including unprojected fields. Inputs are copied.
 * Filters are combined with AND in registration order. Binding errors
 * surface at step. */
int32_t scandal_filter_expr(scandal_handle *, const uint8_t *, size_t);
/* Require non-null, nonempty text or binary in projection i before stepping. */
int32_t scandal_nonempty(scandal_handle *, size_t i);
/* Require a non-null value containing these exact nonempty bytes in projection i.
 * Call before stepping. Literals are copied and combined with AND. */
int32_t scandal_contains(scandal_handle *, size_t i, const uint8_t *, size_t);
/* Require a non-null signed integer or timestamp (microseconds) in [lo, hi].
 * Bounds and exclusions use microseconds since the Unix epoch. No timestamp
 * values are reserved. Export fails if conversion overflows int64_t.
 * A nonzero has_exclusion also rejects excluded. Call before stepping.
 * All conditions on projected columns are combined with AND. */
int32_t scandal_range(scandal_handle *, size_t i, int64_t lo, int64_t hi,
    int32_t has_exclusion, int64_t excluded);
/* Register one dynamic text or binary order key before stepping. NULL,0
 * registers without a cutoff. A non-null pointer supplies a copied byte
 * string, including the empty string. Further calls may tighten the same
 * bound. Ascending keeps <=, descending keeps >=, in byte order. A cutoff
 * rejects nulls. Already scheduled rows may pass an older bound, so the
 * host must still perform the final ordering and limit. */
int32_t scandal_text_bound(scandal_handle *, size_t i, int32_t descending,
    const uint8_t *bytes, size_t len);
/* Before stepping, request candidates for the first want rows by
 * projection index i. Nonzero flags mean descending and NULLs first.
 * Set want to LIMIT + OFFSET, using checked arithmetic. All filters must
 * be pushed down. The host pipeline up to the sort must preserve rows
 * and allow evaluations to be skipped. Totals are mutually exclusive.
 * Output still requires non-null values. All cutoff ties survive.
 * Keep the final sort, offset and limit in the host.
 * Returns 1 on acceptance (unsupported keys fail at step), 0 for a plain
 * scan when want is zero, or -1 on error. */
int32_t scandal_request_topn(scandal_handle *, size_t i, int32_t descending,
                             int32_t nulls_first, uint64_t want);
/* Same contract for n > 0 lexicographic keys, most significant first.
 * Each expr is a vortex.expr.Expr protobuf, as in scandal_filter_expr.
 * Keys and bytes are copied during the call. Floats use total order. */
typedef struct {
    const uint8_t *expr;
    size_t len;
    int32_t descending, nulls_first;
} scandal_order_key;
int32_t scandal_request_topn_exprs(scandal_handle *, const scandal_order_key *,
                                   size_t n, uint64_t want);
/* MORE asks for another step. READ gives offset and length in bytes.
 * BATCH gives length in rows. Complete or release before stepping again.
 * DONE and ERROR are terminal. Other int32_t calls return 0 or ERROR.
 * After ERROR inspect scandal_error, release any batch and close the handle. */
int32_t scandal_step(scandal_handle *, uint64_t now, scandal_event *);
/* Supply exactly the requested bytes, borrowed until return. Passing NULL
 * reports I/O failure. A short read also ends the scan with ERROR. */
int32_t scandal_complete(scandal_handle *, uint64_t now, const uint8_t *data, size_t);
/* Zero-based index. Views borrow the batch until release or close. */
int32_t scandal_column(scandal_handle *, size_t, scandal_view *);
/* Before stepping, allow kind 3 on any binary column. Ordinary columns
 * remain possible in every batch. For kind 3, scandal_codes returns one
 * zero-based index per row, borrowed until release, and the entry count.
 * Pass NULL for codes to query only the count without unpacking indices.
 * The view contains the concatenated entries in index order. */
int32_t scandal_request_dictionaries(scandal_handle *);
int32_t scandal_codes(scandal_handle *, size_t i, const uint32_t **codes, size_t *entries);
/* For kind 3 in the current batch, write out[j] = map[codes[start+j]]
 * for 0 <= j < n. The range must fit the batch and entries must equal
 * the dictionary size. Supply entries readable IDs and n writable IDs
 * in separate buffers. Neither pointer is retained. Discard output on error. */
int32_t scandal_translate_codes(scandal_handle *, size_t i, size_t start,
    const uint32_t *map, size_t entries, uint32_t *out, size_t n);
/* Before stepping, request an optional whole-file reduction on unfiltered
 * signed integer projections. Mark count-only slots before binding. Their
 * sum words are zero and the input value type need not be a signed integer.
 * Eligible nonempty files produce OFFER with the exact row count.
 * Answer once before stepping. Decline or ineligibility gives ordinary batches.
 * Acceptance gives TOTAL partials instead, or ERROR on nulls or scan errors.
 * Discard all partials on error. Each TOTAL represents event.length input
 * rows. Copy its signed two-word
 * sums by projection index and call scandal_release before stepping again. */
int32_t scandal_request_totals(scandal_handle *);
int32_t scandal_count_only(scandal_handle *, size_t i);
int32_t scandal_answer_totals(scandal_handle *, int32_t accept);
int32_t scandal_integer_sum(scandal_handle *, size_t i, int64_t *high, uint64_t *low);
void scandal_release(scandal_handle *);
/* Cancel between calls. Abandon any pending read without completing it.
 * Cancellation sets a terminal error and leaves borrowed batch views valid. */
void scandal_cancel(scandal_handle *);
void scandal_stats(const scandal_handle *, scandal_counts *);
const char *scandal_error(const scandal_handle *); /* NULL or borrowed until close */
/* Close each handle once, even after cancellation or failure. */
void scandal_close(scandal_handle *);
#ifdef __cplusplus
}
#endif
#endif
