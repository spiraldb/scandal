# Evidence and Top-N

On SF1 Vortex at 30 ms the live semi-join and literal list each return 73
rows and open all 46 key blocks. A cold map gets one trial at full possible
return. The price includes a trip less queued bytes. The credit covers only
the buyer's stretch, even though the map and its measured return cover the
whole column. Once bought, other stretches wait on that same proof.

Cursor overlaps an unpriced map with the next exact read when a separate
wait would lose and the later live pages it covers can pay for the map.
It prices them at that page's unread size. A prefix, serial reader or
unresolved refinement gets no such credit. A measured return is the
fraction decided (accept or reject). There is no separate decode credit.

DataFusion chooses the sort schema before consuming any rows. After the
sort, an early scan would have to reread the input. The rule samples the
first open file, first group and first block per deferred column. It charges
up to k distinct blocks per column, an eight-byte address per input row and
a data round at the host link estimate (also a footer round for a directory).
It keeps projected predicate columns with the sort keys. Hydration uses
exact root positions and the ordinary page and refinement decisions.

Both scans share the bound table and its parsed first footer. Cursor releases
other scopes on retirement. Keeping them through the sort needs bounded
retention and accounting. There is no new cache. DuckDB owns its own rule.
