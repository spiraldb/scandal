/* The default bundle reads Parquet, Vortex, Arrow IPC, Lance and DuckDB files
 * and Iceberg, Delta and Lance tables. Select a subset with scandal_formats_select
 * in scandal_table.h. */
#ifndef SCANDAL_FORMATS_H
#define SCANDAL_FORMATS_H
#include "scandal.h"
#ifdef __cplusplus
extern "C" {
#endif
/* Return an owned set. Release it with scandal_formats_free. */
scandal_formats *scandal_formats_default(void);
#ifdef __cplusplus
}
#endif
#endif
