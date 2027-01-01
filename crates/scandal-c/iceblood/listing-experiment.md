# Iceblood suffix reads and listings on simulated S3

C0 counts rows. C2 computes the sum of `AdvEngineID`, the row count and the average of `ResolutionWidth`. Both queries read 100 files covering all 100 million ClickBench rows. All 42 ordered answer hashes matched the native Parquet answer for their query.

Each time cell gives **wall / CPU milliseconds**, with independent medians across three fresh processes. Wall time comes from Iceblood’s query timer. CPU time includes process startup. The last column gives median GET counts in base, suffix and combined order. The base issued 101 HEAD requests per query. The other configurations and native Iceblood issued zero.

| Query | Reader | Base | Suffix only | Combined | GETs |
| --- | --- | ---: | ---: | ---: | ---: |
| C0 | Native Parquet | 248.084 / 80.565 | — | — | 206 |
| C0 | ScanDAL Parquet | 1902.212 / 168.642 | 1473.643 / 151.942 | 301.973 / 113.037 | 202 / 202 / 202 |
| C0 | ScanDAL Vortex | 1098.622 / 143.873 | 640.511 / 109.901 | 189.560 / 89.915 | 111 / 111 / 111 |
| C2 | Native Parquet | 1501.688 / 943.121 | — | — | 2129 |
| C2 | ScanDAL Parquet | 5061.360 / 1030.332 | 2597.652 / 1028.074 | 1328.523 / 1075.146 | 1764 / 1786 / 1771 |
| C2 | ScanDAL Vortex | 1860.380 / 540.927 | 1185.980 / 508.901 | 586.744 / 454.274 | 551 / 553 / 388 |

C0 on ScanDAL Parquet requested 8,126,327 bytes in 202 GETs in all three configurations. The combined run reduced elapsed time with the same GET count and byte volume as suffix only. C2 on Parquet used more CPU in the combined run despite lower wall time. The combined change includes both relation binding and listing execution, so these measurements cannot isolate their individual effects. The results cover two queries on loopback only.

## Reproduction

Use the adapter README’s Iceblood 0.4.2 build and mirror instructions. Run eight workers on eight cores. The simulator adds 30 ms per request and limits each transfer to 100 MiB/s. Prepare these CLI and shim pairs on the Iceblood branch.

* **Base** uses host5 at `bd71bc278` for both. Include native Parquet in this run only.
* **Suffix only** uses the same host5 CLI with the host6 shim at `fa3056f4e`. The CLI dispatches files separately.
* **Combined** uses the host7 CLI with opaque relation binding and listing execution (`87058275e`) and the shim at `ac4ec18dc`.

For each pair, set `IB_PATCHED` to the CLI, `IB_LIB` to the directory containing the selected shim and exporter, and `RESULTS` to a fresh directory. Add `native` after `--arms` for the base run. The driver performs three repetitions.

```sh
LD_LIBRARY_PATH="$IB_LIB" python3 -B "$adapter/clickbench.py" \
    "$IB_NATIVE" "$IB_PATCHED" "$RESULTS" --data "$HITS" --mirror "$mirror" \
    --workers 8 --storage s3 --queries C0 C2 --arms parquet vortex
```
