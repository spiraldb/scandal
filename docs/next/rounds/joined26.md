# Joined26

The measured tree is joined25 at f6b663947 plus joinfilter through
068f4bc03 (including dense projection and candidate vector draining)
and smalldf at 1e83198d1. The DataFusion binary was built at 459dea175.
The subsequent change to 45d324bfe touches only DuckDB and notes.
The joined25 follow-up through 5b3f7aeb1 changes only test fixtures.

## Eight workers

Each sample starts a fresh process, so there is no store reuse between
queries. The initial pass compares all three engines with stored answer
hashes. The two ratios per query, format and host use current Scandal
and the host reader as denominators. A first-pass CPU or wall ratio
above 1.10 selects the pair for three alternating rounds with
`python3 /mnt/nvme/sn/ab.py -w 8 -- BASE -- JOINED`.
Ratios are paired medians. Wall includes process pauses, which matter
especially for short queries. The joined22 column uses the corresponding
paired ratios where available. A dash means no pair was measured then.

Raw results and commands are in `/mnt/nvme/sn/bench/joined26`.

All 780 answers matched the stored hashes (65 queries × two hosts × two
formats × three arms). Of 520 comparisons, 83 qualified for pairing.
32 remained above 1.10× (20 against current Scandal, 12 against the host
reader). CPU exceeded the threshold in 28, wall in 14 and both in 10.
Joined22 recorded paired ratios for 23 of these 32 comparisons.

All-target checks passed in both workspaces, as did the projection,
Parquet and DuckDB join tests and the 2,000-case evaluation generator.
The manual URL fixture test was ignored. No engine repairs.

## Ten largest paired CPU ratios

Each cell gives joined26 / baseline. All ten read fewer bytes. Both
Parquet C23 scans returned ten rows from the scan, against 100 on DuckDB
and 105 on DataFusion with current Scandal. On DuckDB Parquet T4 the
two Scandal scans returned equal row counts in 186 and 147 batches.

Reads and bytes are the harness counters from the first pass. Rows and
nonempty batches are scan outputs from a separate untimed run with
answer checks, counted at DuckDB table scans and DataFusion plan leaves.
Pages count distinct Parquet pages (including dictionaries) or Vortex
segments intersecting successful file reads traced in that run, including
partial overlaps and setup reads. These measure coverage. They do not
count decodes. Scheduling can change the ranges between runs.

|Host|Format|Query|Against|Reads|Bytes|Rows|Pages or segments|Batches|
|---|---|---|---|---:|---:|---:|---:|---:|
|DuckDB|Parquet|C23|current Scandal|466 / 528|305,455,506 / 423,129,900|10 / 100|1,177 / 3,287|7 / 21|
|DuckDB|Parquet|C6|current Scandal|212 / 198|8,573,109 / 14,450,031|1 / 1|36 / 0|1 / 1|
|DuckDB|Parquet|C42|current Scandal|230 / 229|15,056,980 / 21,544,252|17,095 / 12,955|32 / 32|12 / 9|
|DuckDB|Parquet|T4|reader|159 / 126|35,196,034 / 35,521,662|202,087 / 286,909|1,313 / 1,309|186 / 3,664|
|DuckDB|Parquet|C41|current Scandal|238 / 238|15,196,309 / 21,636,587|34,860 / 17,537|50 / 49|20 / 14|
|DuckDB|Vortex|C39|reader|142 / 179|44,073,844 / 58,280,771|722,688 / 722,688|1,062 / 1,146|357 / 372|
|DuckDB|Parquet|C37|current Scandal|229 / 229|14,240,077 / 20,680,355|53,052 / 52,266|41 / 40|35 / 32|
|DuckDB|Parquet|T4|current Scandal|159 / 185|35,196,034 / 35,370,412|202,087 / 202,087|1,313 / 1,313|186 / 147|
|DuckDB|Vortex|C36|reader|146 / 166|25,627,844 / 33,719,407|373,150 / 671,505|1,021 / 1,197|187 / 343|
|DataFusion|Parquet|C23|current Scandal|489 / 480|302,985,306 / 515,784,118|10 / 105|1,147 / 9,489|7 / 17|

## All confirmed losses by paired CPU ratio

Reader means the host's own reader. Bytes Δ is relative to the indicated baseline.

|Host|Format|Query|Against|CPU ×|Wall ×|Joined22 CPU / wall ×|Reads joined/base|Bytes Δ %|
|---|---|---|---|---:|---:|---:|---:|---:|
|DuckDB|Parquet|C23|current Scandal|1.499|1.364|—|466/528|-27.8|
|DuckDB|Parquet|C6|current Scandal|1.485|2.281|1.585 / 1.030|212/198|-40.7|
|DuckDB|Parquet|C42|current Scandal|1.432|0.999|1.415 / 1.022|230/229|-30.1|
|DuckDB|Parquet|T4|reader|1.424|1.154|1.308 / 1.122|159/126|-0.9|
|DuckDB|Parquet|C41|current Scandal|1.365|1.169|1.432 / 1.079|238/238|-29.8|
|DuckDB|Vortex|C39|reader|1.359|1.228|1.217 / 1.192|142/179|-24.4|
|DuckDB|Parquet|C37|current Scandal|1.324|1.099|1.318 / 1.022|229/229|-31.1|
|DuckDB|Parquet|T4|current Scandal|1.320|1.157|—|159/185|-0.5|
|DuckDB|Vortex|C36|reader|1.314|1.438|1.205 / 1.507|146/166|-24.0|
|DataFusion|Parquet|C23|current Scandal|1.313|1.011|—|489/480|-41.3|
|DuckDB|Vortex|C36|current Scandal|1.286|1.319|1.303 / 1.701|146/156|-2.5|
|DataFusion|Parquet|T4|current Scandal|1.258|1.087|—|197/217|-4.1|
|DuckDB|Vortex|C38|current Scandal|1.253|0.954|1.125 / 0.966|141/156|-2.5|
|DuckDB|Parquet|T20|reader|1.250|1.106|1.268 / 1.096|231/138|-1.5|
|DataFusion|Vortex|T7|reader|1.248|1.005|1.205 / 1.014|152/65|-0.6|
|DuckDB|Parquet|T12|reader|1.223|1.141|1.235 / 1.160|322/144|-9.3|
|DataFusion|Vortex|C36|current Scandal|1.206|0.791|1.198 / 0.654|173/183|+0.2|
|DuckDB|Parquet|C0|current Scandal|1.195|0.992|—|198/198|-44.9|
|DuckDB|Vortex|C42|current Scandal|1.192|1.079|1.120 / 1.013|128/135|-6.8|
|DuckDB|Parquet|T9|reader|1.182|1.061|1.747 / 1.260|267/134|-0.8|
|DuckDB|Vortex|C37|current Scandal|1.172|0.646|1.087 / 0.961|130/137|-5.6|
|DuckDB|Parquet|C40|current Scandal|1.154|0.879|1.292 / 0.982|236/246|-28.5|
|DataFusion|Parquet|C41|reader|1.140|0.984|1.170 / 1.007|266/174|-74.5|
|DuckDB|Vortex|C0|current Scandal|1.135|0.549|—|109/109|-9.1|
|DuckDB|Parquet|C38|current Scandal|1.117|0.869|1.265 / 1.083|236/229|-14.5|
|DuckDB|Vortex|T5|current Scandal|1.113|1.017|1.324 / 1.074|188/150|-0.0|
|DuckDB|Vortex|T9|reader|1.113|0.887|2.161 / 1.633|262/42|-0.8|
|DuckDB|Vortex|T16|reader|1.108|1.025|—|21/5|-20.2|
|DuckDB|Vortex|C41|current Scandal|1.040|1.146|0.982 / 0.983|136/143|-4.0|
|DataFusion|Vortex|C20|current Scandal|1.007|1.130|1.043 / 0.896|1578/2375|+0.2|
|DuckDB|Parquet|T2|reader|0.982|1.168|—|55/50|-14.6|
|DataFusion|Parquet|C23|reader|0.769|1.124|—|489/661|-60.3|
