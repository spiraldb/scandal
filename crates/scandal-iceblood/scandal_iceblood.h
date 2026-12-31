#ifndef SCANDAL_ICEBLOOD_H
#define SCANDAL_ICEBLOOD_H
#include "scandal.h"
#ifdef __cplusplus
extern "C" {
#endif

/* This library supplies Parquet. */
scandal_formats *scandal_iceblood_formats_default(void);

typedef struct scandal_iceblood_vectors scandal_iceblood_vectors;
/* Only the private ibq_vectors projection path returns narrow integer views.
 * Values are native-endian and offsets carry the same validity as kind 1. */
enum {
    IBSC_I8 = 6, IBSC_I16, IBSC_I32, IBSC_U8, IBSC_U16, IBSC_U32
};
typedef struct scandal_iceblood_view {
    uint32_t kind; /* 1 signed 64-bit integers, 2 bytes, 3 dictionary entries, 4 unsigned 64-bit integers, 5 nullable bytes */
    const uint8_t *values;
    const uint64_t *offsets; /* Kinds 2, 3 and 5 store byte ranges [i, i+1).
        Kind 5 appends validity words after the row count + 1 offsets.
        Kind 1 stores optional validity words, NULL if all valid. Bit i % 64
        of word i / 64 is set for valid row i, least significant bit first. */
    uint64_t bytes;
} scandal_iceblood_view;

/* Consume one batch. Signed integers and bytes may have nulls. Timestamps use microseconds.
 * Allow kind 3 for byte columns by setting dictionaries. The result owns
 * every view and code array until release, including after cancellation.
 * After an error on the vectors only release them. */
scandal_iceblood_vectors *scandal_iceblood_vectors_export(
    scandal_batch *, size_t columns, bool dictionaries, scandal_error **err);
bool scandal_iceblood_column(scandal_iceblood_vectors *, size_t column,
                             scandal_iceblood_view *, scandal_error **err);
/* Kind 3 only. One checked index per row. Pass NULL for codes to get just
 * the entry count without validating indices. */
bool scandal_iceblood_codes(scandal_iceblood_vectors *, size_t column,
                            const uint32_t **codes, size_t *entries, scandal_error **err);
/* Translate n rows starting at start directly into Iceblood's ID vector.
 * The map contains exactly entries IDs and must be disjoint from out.
 * On failure discard out, which may be partially written. */
bool scandal_iceblood_translate_codes(
    scandal_iceblood_vectors *, size_t column, size_t start, const uint32_t *map,
    size_t entries, uint32_t *out, size_t n, scandal_error **err);
void scandal_iceblood_release(scandal_iceblood_vectors *);

#ifdef __cplusplus
}
#endif
#endif
