# Joined27 review checks

* 1. An omitted input lost its slot under eviction. Planning holds the slot and walks proof and refinement roots as cells. The regression forces eviction between pricing and use. It does not attempt to observe a change in the learned hit rate.
* 6A and 7.2. A high-density oversized entry displaced useful entries. Only an empty store accepts it. DuckDB file identity now distinguishes argument boundaries.
* 18.3. Vortex shares the parsed schema and lazy layout with a decoder containing format registries. The bind's session token is released. Load issued the wrong revision even though reuse used the pin. Both now resolve through the same names. Parquet's offset did not fail. The trailer request fixes the length and any extra prefix is a separate input.
* 5.1–5.4 and 8.1. Reproduced missing column orders, a zero-count PLAIN encoding, an empty position page hiding the next page, invalid positions for zero rows, omitted constant definitions, empty dictionary lists and absent validity for an empty nullable struct. The Lance writer round trip alone missed the omitted streams. Direct page tests reproduced them.
* 19. Removed unused link calculations, Span::footer, the write-only chunk index, the impossible absent Iceberg flag plan and Lance's smallvec dependency. Cell::trailer serves Toy and Tablet. File::now uses its start. [List measurements](lattice.md) show 1 and 2 decodes for nullness and length against 3 for whole lists. No host comparison established a loss. Host integration remains unfinished. The levels tests still use Piece.values.

2,000 generated Parquet files, four scans per file sharing 1 KiB, against parquet-rs. Targeted tests only.
Single-worker ab.py against joined27, Vortex, three alternating pairs. C21 on dq10 used 1.034× CPU (1.008–1.050), 257 reads on both builds and about 198 MB. T9 at SF1 used 1.007× (1.003–1.022), 260–265 vs 263–268 reads and about 71 MB. No cause isolated for the C21 increase.
