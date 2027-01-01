# Glossary

| Term | Meaning |
| --- | --- |
| <a id="adapter"></a>Adapter | The code that connects ScanDAL to one host, such as the DuckDB adapter. |
| <a id="batch"></a>Batch | A run of result rows handed to the host at once. |
| <a id="cell"></a>Cell | A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value. |
| <a id="condition"></a>Condition | One of the parts of a filter that are joined by `AND`. |
| <a id="evidence"></a>Evidence | What we know about a row and a condition: it passes (`in`), it fails (`out`), or it has to be tested (`maybe`). |
| <a id="fact"></a>Fact | Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter. |
| <a id="host"></a>Host | The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop. |
| <a id="page"></a>Page | A run of values in a column that is decoded together. The word is Parquet's, and we use it for every format. |
| <a id="plan"></a>Plan | The tree with which a format describes a file or a table. |
| <a id="refinement"></a>Refinement | A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index. |
| <a id="runtime-filter"></a>Runtime filter | A filter that a join or a Top-N produces while the scan is running. |
| <a id="seat"></a>Seat | One of a scan's fixed worker slots, holding its per-worker scratch state. A host thread claims a seat through a Worker handle while stepping the scan. |
| <a id="stretch"></a>Stretch | A range of rows in a file that is filtered together. |
| <a id="task"></a>Task | One step of work, such as decoding a page or testing a condition on a stretch. |
| <a id="worker"></a>Worker | A mutable handle through which a host thread or async task claims a seat and steps a scan. It can move between threads between steps. |
| <a id="zone"></a>Zone | A run of rows that one statistic summarizes, such as a Parquet page or row group, or a Vortex zone spanning several pages. |
