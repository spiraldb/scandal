# Lance datasets in SQL

Both hosts list _versions and pin the newest committed manifest at bind, including
inverted version names. next_lance('dir') takes an optional second version number
in DataFusion or version=N in DuckDB. The host reads the manifest and supplies
missing object lengths. The table reader resolves field IDs and deletes. The
manifest supplies live rows and schema nullability. The 2.2 footers in these
datasets supply no column bounds or null counts. Separate zone indexes are unused.

compare uses table=path.lance and --engines cursor. With MODES=cursor,
duckdb_native_suites takes tpchl and the SF1 directory, or lance and the hits stem.
DuckDB includes pushed comparisons in scan identity so T22's two averages stay separate.
FullZip omits absent controls and validity. Vortex validates UTF-8 in shared buffers.

Raise Lance when Lance and Vortex accept the same pco release.
Until then both host builds use the workspace pin of 14.0.3.

Using Ohm release builds at eight workers, both hosts read the default 2.2 datasets
written by Lance 15.0.0. All 22 SF1 and 43 ClickBench answer hashes per host
matched that host's stored Parquet output on the same SQL. No manifest or footer
was refused. The reader needed no additional definitions.
