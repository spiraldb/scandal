#ifndef SCANDAL_VECTORS_H
#define SCANDAL_VECTORS_H
#include "scandal.h"
#ifdef __cplusplus
extern "C" {
#endif

/* This library supplies Parquet. */
scandal_formats *scandal_formats_default(void);

typedef struct scandal_vectors scandal_vectors;
typedef struct scandal_view {
    uint32_t kind; /* 1 signed 64-bit integers, 2 bytes, 3 dictionary entries, 4 unsigned 64-bit integers */
    const uint8_t *values;
    const int32_t *offsets; /* byte ranges [i, i+1) for kind 2 or 3 */
    uint64_t bytes;
} scandal_view;

/* Consume one batch of non-null columns. Timestamps use microseconds.
 * Allow kind 3 for byte columns by setting dictionaries. The result owns
 * every view and code array until release, including after cancellation.
 * After an error on the vectors only release them. */
scandal_vectors *scandal_vectors_export(scandal_batch *, size_t columns, bool dictionaries,
                                         scandal_error **err);
bool scandal_column(scandal_vectors *, size_t column, scandal_view *, scandal_error **err);
/* Kind 3 only. One index per row. Pass NULL for codes to get just the count. */
bool scandal_codes(scandal_vectors *, size_t column, const uint32_t **codes,
                   size_t *entries, scandal_error **err);
/* Write n translated IDs from start into separate storage using a map of
 * exactly entries IDs. The translated IDs belong to the caller. */
bool scandal_translate_codes(scandal_vectors *, size_t column, size_t start,
                             const uint32_t *map, size_t entries, uint32_t *out,
                             size_t n, scandal_error **err);
void scandal_release(scandal_vectors *);

#ifdef __cplusplus
}
#endif
#endif
