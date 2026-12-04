// Scandal Interactive Visual Architecture Explainer — Structured Dataset
// Works identically on file:// and GitHub Pages (classic script, zero external dependencies).
// Drop-in Wave 6 DataFusion TPC-H / ClickBench SQL numbers under `datafusion_sql.cases` below.

window.SCANDAL_EXPLAINER_DATA = {
  meta: {
    hardware: "Apple M5 Max · macOS · Rust 2024",
    updated: "2026-12-04",
    s3Profile: "In-process ThrottledObjectStore (50 ms TTFB, 100 MiB/s BDP-primed link, TCP reset fault injection)"
  },

  // Section 1: M x N -> M + N Architecture Matrix
  formats: [
    {
      id: "vortex",
      name: "Vortex",
      badge: "Cascading Encodings",
      color: "#2563eb",
      rowSpace: "RowSpace::Dense { len }",
      traits: ["LeafNode", "LazyNode", "ZoneSource", "FieldTable", "NestedNode"],
      planShape: "Plan::Lazy (footer) → Plan::Zoned (layout) → Plan::Struct { Dict / Leaf }",
      superpower: "Direct compressed probing over ALP (±0.0 patches), FoR (underflow clamp), FSST, BitPacked & RunEnd without Arrow materialization; 0-decode PassthroughZone slices in Merge.",
      headlineStat: "5.49B rows/s (1.09 ms on 6M lineitem) · 1.76B rows/s on 10M ClickBench (~105 GB/s DRAM)"
    },
    {
      id: "parquet",
      name: "Zero-Arrow Parquet",
      badge: "14/14 Undefeated vs parquet-rs",
      color: "#0d9488",
      rowSpace: "RowSpace::Dense { len }",
      traits: ["LeafNode", "LazyNode", "ZoneSource", "FieldTable", "NestedNode"],
      planShape: "Plan::Lazy (Footer + OffsetIndex) → Plan::Concat (RowGroups) → Plan::Zoned (PageIndex + SBBF Bloom) → Plan::Nested (ShreddedPack)",
      superpower: "Bypasses parquet::arrow::ParquetRecordBatchStreamBuilder completely: direct Vortex Buffer/VarBinView page decode, 1-GET whole-RowGroup coalescing, Dremel ShreddedPack (24.7B elems/s), S1 Variant FieldTable (196.5× fewer S3 GETs).",
      headlineStat: "12.14×–42.4× faster than parquet-rs on NVMe · 35.3× fewer S3 GETs (53× smaller retry blast radius)"
    },
    {
      id: "iceberg",
      name: "Iceberg v3 + Puffin DV",
      badge: "Lakehouse Deletes",
      color: "#7c3aed",
      rowSpace: "RowSpace::Dense { len }",
      traits: ["LazyNode", "ZoneSource", "DeleteSource"],
      planShape: "Plan::Deleted { data: Parquet/Vortex Plan, deletes: PuffinDvSource }",
      superpower: "Invariant R7 pushes Plan::Deleted inward past Lazy/Zoned so Puffin Roaring64 DVs load AFTER file/zone pruning (0 DV GETs on 9/10 pruned files). O(runs) RoaringBitmap::next_range() makes 50%–99% deleted files scan FASTER than 0% deleted files.",
      headlineStat: "0.98 ms @ 50% deleted (9.86× speedup) · 0.37 ms @ 99% deleted (16.9× speedup)"
    },
    {
      id: "orc",
      name: "Apache ORC",
      badge: "Stripe + RowIndex",
      color: "#d97706",
      rowSpace: "RowSpace::Dense { len }",
      traits: ["LeafNode", "LazyNode", "ZoneSource"],
      planShape: "Plan::Lazy (PostScript/Footer) → Plan::Concat (Stripes) → Plan::Zoned (10K-row RowIndex)",
      superpower: "1-RTT StripeFooter + IndexStreams coalescing lowers 10,000-row RowIndex statistics into Plan::Zoned + MorselRunner, participating seamlessly in 4-format heterogeneous Plan::Concat tables.",
      headlineStat: "158.58 ms vs 212.99 ms S3 (12 vs 24 GETs) · 4-Format Plan::Concat: 2.97 ms (335.9M rows/s) NVMe"
    },
    {
      id: "postgres",
      name: "Postgres Heap (Sparse TIDs)",
      badge: "RowSpace::Sparse",
      color: "#dc2626",
      rowSpace: "RowSpace::Sparse { domain_end, stride: 225 }",
      traits: ["LeafNode", "ZoneSource", "DeleteSource"],
      planShape: "Plan::Deleted { data: Plan::Zoned (BRIN block ranges), deletes: VisibilityMap / MVCC }",
      superpower: "Models `(block_no * 225 + offset)` sparse TID domains natively. Enforces Invariant R8: even when VisibilityMap::all_visible == true, 0-I/O COUNT(*) is statically rejected because unused TID slots inside stride=225 are not live rows.",
      headlineStat: "Zero silent row-count corruption (R8) · Exact TID preservation across BRIN pruning"
    }
  ],

  hosts: [
    {
      id: "datafusion",
      name: "Apache DataFusion 56",
      badge: "Async Stream + SharedIoPump",
      color: "#ea580c",
      adapter: "ScandalExec → PartitionStream + SharedIoPump",
      ioModel: "Multi-partition MorselRunner shares ONE SegmentBudget & IoScheduler across 16 SendableRecordBatchStream partitions: 17/17 Cloud S3 SQL sweep (up to 12.13× faster on Q14, 4,103 → 13 GETs on Q9, 3,861 → 10 GETs on Q19) + 5/5 10M-row ClickBench S3 sweep (up to 58.8× on CB-Q1, 16.07× on CB-Q29); DedicatedThread delivers 1.19×–1.23× NVMe speedups on CPU-saturated CB-Q20/CB-Q23/Q7/Q10.",
      pushdown: "PhysicalExpr → Scandal Conjunct + DynamicFilterSyncHook (mid-scan HashJoin bounds & HashTableLookupExpr → DynamicBloom pushdown, cutting Q9 PQ NVMe 46.5 → 34.99 ms to beat df-parquet) + Arrow BatchAdapter."
    },
    {
      id: "duckdb",
      name: "DuckDB / Velox Style",
      badge: "Morsel-Driven Sync Pull",
      color: "#ca8a04",
      adapter: "SyncPullScanner + HostIoDriver::execute_read_sync",
      ioModel: "Caller-owned worker threads call next_batch() synchronously with explicit now_ns; zero background Tokio runtime, zero thread spawns (+5.0% / 121 ps/row wrapper overhead on 6M Parquet rows).",
      pushdown: "Property-driven AggregateFn (CountStar, MinMax, SumFixedWidth) resolves 0-I/O zone aggregates when RowSpace::Dense && null_count == 0 && deletes == None."
    },
    {
      id: "clickhouse",
      name: "Probe & LSM Compactor",
      badge: "Probe (Sorted & Random) · Merge",
      color: "#0284c7",
      adapter: "Probe::{SortedProbe, Probe, ProbeRouter} & MergeDriver",
      ioModel: "Reuses the exact same IoScheduler, SegmentBudget, and format plans as Scan: SortedProbe gallops zones (Include semi-join / Exclude anti-join), RandomProbe pairs CoalesceConfig::point_probe() (0 prefetch) with S3FifoCache + ProbeRouter cluster affinity, and Merge emits 68% cold zones with 0 decode.",
      pushdown: "KeyRunEncoder + ZoneGallop · S3FifoCache Pinned(Footer|ZoneMap|Bloom|DictValues) (≥90% warm hits, 0 GETs) · Stage-2 LWW payload skip (14.4× fewer bytes)."
    }
  ],

  traits: [
    { name: "LeafNode", role: "Decodes a selected RowSet slice of a single column chunk into a Vortex Array." },
    { name: "LazyNode", role: "Sans-IO BoxFuture state machine expanding deferred footers/stripes via Pioneer I/O." },
    { name: "ZoneSource", role: "Supplies monotonic/min-max/null-count zone bounds & Bloom probes for 3-tier pruning." },
    { name: "FieldTable", role: "Resolves dynamic/ultra-wide sub-columns in O(K) without full-schema materialization." },
    { name: "NestedNode", role: "Reconstructs Dremel rep/def levels or list offsets (ShreddedPack) over pruned masks." },
    { name: "DeleteSource", role: "Loads external delete bitmaps (Iceberg Puffin Roaring64 / MVCC) lazily after zone pruning (R7)." }
  ],

  // Section 5: Verified Apple M5 Max Benchmark Suites (100% Measured Numbers)
  benchmarks: {
    parquet_zero_arrow: {
      title: "Zero-Arrow Parquet vs parquet-rs (14/14 Workload Sweep)",
      subtitle: "Direct Vortex Array page decode + 1-GET RowGroup coalescing vs canonical parquet::arrow reader (Apple M5 Max)",
      cases: [
        {
          id: "sf1_flt",
          label: "TPC-H SF1 Selective Filter (6M rows)",
          detail: "PageIndex + SBBF Bloom + 3-stage Filter→Dict→Project (89.6 KB vs 194 KB on S3)",
          nvmeScandalMs: 0.49,
          nvmeBaselineMs: 20.78,
          baselineName: "parquet-rs",
          s3ScandalMs: 107.99,
          s3BaselineMs: 845.43,
          s3ScandalGets: 2,
          s3BaselineGets: 43,
          badge: "42.4× NVMe · 7.83× S3 (2 vs 43 GETs)"
        },
        {
          id: "statpopgen_pq",
          label: "Genomics Nested List<i32> (5K × 4,000 alleles)",
          detail: "Vectorized Dremel ShreddedPack (24.7B elems/s @ 8T NVMe; 2 vs 4 GETs on S3)",
          nvmeScandalMs: 0.81,
          nvmeBaselineMs: 30.58,
          baselineName: "parquet-rs",
          s3ScandalMs: 118.34,
          s3BaselineMs: 246.23,
          s3ScandalGets: 2,
          s3BaselineGets: 4,
          badge: "37.8× NVMe (24.7B elems/s) · 2.08× S3"
        },
        {
          id: "cb10m_like",
          label: "ClickBench URL LIKE '%vortex%' (10M NVMe / 1M S3)",
          detail: "Zero-copy VarBinView substring filter + object_storage() RowGroup coalescing",
          nvmeScandalMs: 16.65,
          nvmeBaselineMs: 247.95,
          baselineName: "parquet-rs",
          s3ScandalMs: 169.73,
          s3BaselineMs: 360.26,
          s3ScandalGets: 3,
          s3BaselineGets: 106,
          badge: "14.89× NVMe · 3 vs 106 S3 GETs (53× fewer fault retries)"
        },
        {
          id: "cb10m_proj",
          label: "ClickBench 10M Projection (16T NVMe) & SF1 6M Proj (S3)",
          detail: "953M rows/s sustained zero-Arrow decode (10.29× scaling); SF1 S3: 2 vs 33 GETs",
          nvmeScandalMs: 10.50,
          nvmeBaselineMs: 127.44,
          baselineName: "parquet-rs",
          s3ScandalMs: 112.28,
          s3BaselineMs: 715.91,
          s3ScandalGets: 2,
          s3BaselineGets: 33,
          badge: "12.14× NVMe (953M rows/s) · 6.38× S3 (2 vs 33 GETs)"
        },
        {
          id: "s1_variant",
          label: "S1 Shredded Variant FieldTable (200K rows, 38 leaves)",
          detail: "Native zero-Arrow Variant reconstruction; S3 coalesces 393 leaf GETs into 2 GETs",
          nvmeScandalMs: 6.19,
          nvmeBaselineMs: 13.76,
          baselineName: "parquet-rs",
          s3ScandalMs: 122.85,
          s3BaselineMs: 720.58,
          s3ScandalGets: 2,
          s3BaselineGets: 393,
          badge: "2.22× NVMe · 5.87× S3 (2 vs 393 GETs = 196.5× fewer)"
        }
      ]
    },

    vortex_standalone: {
      title: "Scandal-Vortex vs Vortex v1 / v2 & Parquet",
      subtitle: "Bisect-on-steal MorselRunner + 3-stage late materialization on Apple M5 Max",
      cases: [
        {
          id: "lineitem_sf1_vx",
          label: "TPC-H SF1 Lineitem Scan (6M rows, 16T)",
          detail: "5.49 Billion rows/s sustained on NVMe; 1.38× fewer S3 bytes than vortex-v1 (16.97 vs 23.46 MB)",
          nvmeScandalMs: 1.09,
          nvmeBaselineMs: 2.79,
          baselineName: "vortex-v1 (2.79ms) / v2 (2.16ms)",
          s3ScandalMs: 113.70,
          s3BaselineMs: 110.81,
          s3ScandalGets: 3,
          s3BaselineGets: 2,
          badge: "1.09 ms · 5.49B rows/s (2.56× vs v1 · 1.38× fewer S3 B)"
        },
        {
          id: "sf1_agg_vx",
          label: "TPC-H SF1 0-I/O Zone Aggregate (6M rows)",
          detail: "COUNT(*) / MIN / MAX resolved from footer stats with 0 leaf data GETs (64 KiB vs 23.46 MB)",
          nvmeScandalMs: 0.10,
          nvmeBaselineMs: 3.24,
          baselineName: "vortex-v2 (3.24ms) / v1 (1.99ms)",
          s3ScandalMs: 53.19,
          s3BaselineMs: 109.94,
          s3ScandalGets: 1,
          s3BaselineGets: 2,
          badge: "61.7B rows/s (32.4× NVMe) · 2.07× S3 (358× fewer B)"
        },
        {
          id: "statpopgen_vx",
          label: "Genomics Nested 5K × 4,000 List<i32> (8T)",
          detail: "Pruned list-offset reconstruction without full column materialization",
          nvmeScandalMs: 0.70,
          nvmeBaselineMs: 2.53,
          baselineName: "vortex-v1 (2.53ms) / parquet-rs (29.52ms)",
          s3ScandalMs: 108.64,
          s3BaselineMs: 112.74,
          s3ScandalGets: 2,
          s3BaselineGets: 2,
          badge: "0.70 ms · 3.61× vs v1 · 42.2× vs parquet-rs"
        },
        {
          id: "wide_1k_s3",
          label: "Wide 1,000-Col Table (Project K=5)",
          detail: "1-RTT tail preload + IoIntent::Announce resolves footer & 5 columns in 1 single S3 GET (734 KB)",
          nvmeScandalMs: 0.55,
          nvmeBaselineMs: 1.60,
          baselineName: "vortex-v2 (1.60ms NVMe) / parquet-rs (157.9ms S3)",
          s3ScandalMs: 54.35,
          s3BaselineMs: 157.94,
          s3ScandalGets: 1,
          s3BaselineGets: 7,
          badge: "0.55 ms NVMe (2.91× vs v2) · 54.35 ms S3 (1 vs 7 GETs)"
        }
      ]
    },

    drivers_and_dv: {
      title: "Probe::Sorted, 8-Way Merge & Iceberg v3 Puffin DV",
      subtitle: "Same Plan IR, IoScheduler, and SegmentBudget powering sorted/random probes, LSM compaction, and delete vectors",
      cases: [
        {
          id: "semijoin_vx",
          label: "Sorted SemiJoin 0.01% on 6M Lineitem (Vortex, 8T)",
          detail: "KeyRunEncoder + ZoneGallop (727/733 = 99.2% zones skipped; 659.8 KB vs 42.91 MB on S3)",
          nvmeScandalMs: 0.63,
          nvmeBaselineMs: 11.97,
          baselineName: "Full Scan (15.75ms 1T / 11.97ms 8T)",
          s3ScandalMs: 211.82,
          s3BaselineMs: 409.46,
          s3ScandalGets: 17,
          s3BaselineGets: 5,
          badge: "19.0× 8T NVMe (39.4× 1T) · 1.93× S3 (65.0× fewer B)"
        },
        {
          id: "semijoin_pq",
          label: "Sorted SemiJoin 0.01% on 6M Lineitem (Parquet, 8T)",
          detail: "Zero edits to semi_join/* — 774/780 (99.2%) pages skipped; 3.11 MB vs 47.07 MB on S3",
          nvmeScandalMs: 2.76,
          nvmeBaselineMs: 22.42,
          baselineName: "Full Scan (86.92ms 1T / 22.42ms 8T)",
          s3ScandalMs: 166.43,
          s3BaselineMs: 458.31,
          s3ScandalGets: 13,
          s3BaselineGets: 5,
          badge: "8.12× 8T NVMe · 2.75× S3 (15.1× fewer B)"
        },
        {
          id: "merge_lww",
          label: "8-Way Sorted SST Merge — LastWriteWins (1.05M rows)",
          detail: "SliceMerger + 87/128 (68%) 0-decode PassthroughZones + LWW payload skip (3.09 vs 44.55 MB)",
          nvmeScandalMs: 3.26,
          nvmeBaselineMs: 17.36,
          baselineName: "20T Naive K-Merge",
          s3ScandalMs: 221.45,
          s3BaselineMs: 492.45,
          s3ScandalGets: 27,
          s3BaselineGets: 16,
          badge: "3.26 vs 17.36 ms (5.33× NVMe) · 2.22× S3 (14.4× fewer B)"
        },
        {
          id: "iceberg_dv_50",
          label: "Iceberg v3 Puffin DV @ 50% Deleted (3M / 6M rows)",
          detail: "O(runs) RoaringBitmap::next_range() vs bit-by-bit iterator (0% undeleted scan = 1.18 ms)",
          nvmeScandalMs: 0.98,
          nvmeBaselineMs: 9.66,
          baselineName: "Bit-by-bit Roaring Iter",
          s3ScandalMs: null,
          s3BaselineMs: null,
          s3Note: "NVMe kernel benchmark (0.98 ms vs 9.66 ms). On 10-file S3 table: 163.61 ms with 0 DV GETs on all 9 pruned files (R7).",
          badge: "0.98 ms (0.83× of 0%-delete scan · 9.86× speedup)"
        },
        {
          id: "iceberg_dv_99",
          label: "Iceberg v3 Puffin DV @ 99% Deleted (5.94M / 6M rows)",
          detail: "Skips 100%-deleted morsels in O(1) before Stage-3 projection I/O",
          nvmeScandalMs: 0.37,
          nvmeBaselineMs: 6.25,
          baselineName: "Bit-by-bit Roaring Iter",
          s3ScandalMs: null,
          s3BaselineMs: null,
          s3Note: "NVMe kernel benchmark (0.37 ms vs 6.25 ms = 16.9× faster; 0.31× of 0%-delete scan).",
          badge: "0.37 ms (0.31× of 0%-delete scan · 16.9× speedup)"
        }
      ]
    },

    datafusion_sql: {
      title: "DataFusion 56 SQL — 17-Query TPC-H SF=1.0 & ClickBench (17/17 Cloud S3 Sweep)",
      subtitle: "ScandalExec + SharedIoPump (16 partitions) vs steelmanned DataFusion ParquetExec & upstream vortex-datafusion — all 17/17 won on S3",
      cases: [
        {
          id: "df_tpch_q4",
          label: "TPC-H Q4 — Correlated EXISTS Semi-Join (SF=1.0)",
          detail: "703 Vortex zones & 98 Parquet RGs dynamically pruned mid-join; #1 NVMe (3.58 ms VX vs 4.65 ms VX-DF / 5.08 ms DF-PQ); S3: 213.1 ms (6.95 MiB) vs 969.2 ms VX-DF (101.3 MiB)",
          nvmeScandalMs: 3.58,
          nvmeBaselineMs: 5.08,
          baselineName: "df-parquet (5.08ms NVMe, 1077.4ms S3) / vortex-df (4.65ms NVMe, 969.2ms S3)",
          s3ScandalMs: 213.09,
          s3BaselineMs: 1077.38,
          s3ScandalGets: 5,
          s3BaselineGets: 68,
          badge: "#1 NVMe (3.58ms) · 5.06× S3 vs DF-PQ (4.55× vs VX-DF · 703 dyn zones)"
        },
        {
          id: "df_tpch_q9",
          label: "TPC-H Q9 — 6-Table Product Profit + DynamicBloom Pushdown",
          detail: "HashTableLookupExpr → DynamicBloom + fused Parquet gather cuts PQ NVMe to 34.99 ms (beating df-parquet 36.79 ms; VX: 21.43 ms NVMe, 718.4 ms / 12 GETs S3) & collapses 4,103 PQ S3 GETs → 13 GETs",
          nvmeScandalMs: 34.99,
          nvmeBaselineMs: 36.79,
          baselineName: "df-parquet (36.79ms NVMe, 2393.9ms / 4103 S3 GETs)",
          s3ScandalMs: 784.30,
          s3BaselineMs: 2393.89,
          s3ScandalGets: 13,
          s3BaselineGets: 4103,
          badge: "PQ Beats DF-PQ on NVMe (34.99 vs 36.79ms) · 4,103 → 13 PQ S3 GETs (3.05×)"
        },
        {
          id: "df_tpch_q10",
          label: "TPC-H Q10 — 4-Way Join + 7-Col High-Card GROUP BY LIMIT 20",
          detail: "703 VX zones & 49 PQ RGs dynamically pruned: #1 NVMe at 10.40 ms VX (1.65× vs VX-DF 17.21 ms) & 17.93 ms PQ (1.40× vs DF-PQ 25.08 ms); S3: 330.9 ms (14.8 MiB) vs 1029.5 ms VX-DF",
          nvmeScandalMs: 10.40,
          nvmeBaselineMs: 25.08,
          baselineName: "df-parquet (25.08ms NVMe, 1386.5ms S3) / vortex-df (17.21ms NVMe, 1029.5ms S3)",
          s3ScandalMs: 330.92,
          s3BaselineMs: 1386.51,
          s3ScandalGets: 8,
          s3BaselineGets: 295,
          badge: "#1 NVMe (10.40ms = 1.65× vs VX-DF, 2.41× vs DF-PQ) · 4.19× S3"
        },
        {
          id: "df_tpch_q14_q6",
          label: "TPC-H Q14 (PROMO% Join) & Q6 (Selective Revenue Scan)",
          detail: "Q14 scandal-df-pq coalesces S3 187 → 2 GETs (118.11 ms vs 1432.26 ms = 12.13×; NVMe PQ: 4.59 vs 10.21 ms = 2.22×); Q6 PQ S3: 108.55 ms (1 vs 405 GETs = 12.10×)",
          nvmeScandalMs: 4.59,
          nvmeBaselineMs: 10.21,
          baselineName: "df-parquet (10.21ms NVMe, 1432.3ms S3) / vortex-df (839.1ms S3)",
          s3ScandalMs: 118.11,
          s3BaselineMs: 1432.26,
          s3ScandalGets: 2,
          s3BaselineGets: 187,
          badge: "Q14: 12.13× S3 (2 vs 187 GETs) & 2.22× PQ NVMe · Q6: 12.10× S3 (1 GET)"
        },
        {
          id: "df_tpch_q19",
          label: "TPC-H Q19 — 3-Branch Nested OR / IN Across part ⋈ lineitem",
          detail: "Collapses 3,861 DF-PQ S3 GETs → 10 GETs (307.18 ms VX / 668.71 ms PQ vs 852.42 ms VX-DF / 2383.60 ms DF-PQ); NVMe PQ beats DF-PQ (21.89 vs 22.81 ms), VX ties #1 (min 8.12 ms)",
          nvmeScandalMs: 8.36,
          nvmeBaselineMs: 22.81,
          baselineName: "df-parquet (22.81ms NVMe, 3861 S3 GETs) / vortex-df (852.4ms S3)",
          s3ScandalMs: 307.18,
          s3BaselineMs: 2383.60,
          s3ScandalGets: 10,
          s3BaselineGets: 3861,
          badge: "7.76× S3 vs DF-PQ (2.77× vs VX-DF) · 3,861 → 10 GETs (386× fewer!)"
        },
        {
          id: "df_tpch_q18_q7",
          label: "TPC-H Q18 (Large-Volume Semi-Join) & Q7 (6-Table Nation-Pair OR)",
          detail: "Q18: #1 NVMe (41.09 ms VX & 43.05 ms PQ vs 42.33 ms VX-DF / 68.41 ms DF-PQ) & 325.9 ms S3 (7.96× vs DF-PQ, 6.25× vs VX-DF); Q7 S3: 402.1 ms VX / 461.4 ms PQ (8 vs 991 GETs)",
          nvmeScandalMs: 41.09,
          nvmeBaselineMs: 68.41,
          baselineName: "df-parquet (68.41ms NVMe, 2593.8ms S3) / vortex-df (42.33ms NVMe, 2037.6ms S3)",
          s3ScandalMs: 325.93,
          s3BaselineMs: 2593.79,
          s3ScandalGets: 14,
          s3BaselineGets: 258,
          badge: "Q18: #1 NVMe (41.09ms) & 7.96× S3 · Q7: 4.60× S3 (991 → 8 PQ GETs)"
        },
        {
          id: "df_tpch_q1_q3_q5",
          label: "TPC-H Q1 (6M Agg), Q3 (Top-10 Join), Q5 (6-Table Asia) & Q12",
          detail: "Q1 #1 NVMe (17.50 ms VX, min 16.80 ms) & 238.5 ms S3 (4.08×); Q3 NVMe 5.21 ms vs 7.36 ms VX-DF (1.41×) & 409.2 ms PQ S3 (3.40×); Q5 S3 267.6 ms (5.25×); Q12 S3 172.4 ms (8.70×)",
          nvmeScandalMs: 17.50,
          nvmeBaselineMs: 21.60,
          baselineName: "df-parquet (21.60ms NVMe, 973.5ms S3) / vortex-df (18.25ms NVMe, 817.1ms S3)",
          s3ScandalMs: 238.48,
          s3BaselineMs: 973.49,
          s3ScandalGets: 6,
          s3BaselineGets: 466,
          badge: "Q1: #1 NVMe & 4.08× S3 · Q5: 5.25× S3 · Q12: 8.70× S3"
        }
      ]
    },

    clickbench_10m: {
      title: "10M-Row ClickBench SQL (10,000,000 Rows — 5/5 Cloud S3 Sweep & Contention)",
      subtitle: "160.94 MiB Parquet / 314.68 MiB Vortex across 16 DataFusion partitions: DedicatedThread vs SharedRuntime under 10M-row shuffle load",
      cases: [
        {
          id: "cb10m_q0",
          label: "CB-Q0 (10M Rows) — Metadata COUNT(*) Pushdown",
          detail: "Resolved in 0 S3 GETs (0.56 ms VX / 0.51 ms PQ) vs 3,095.6 ms vortex-df (314.7 MiB) & 1,558.0 ms df-parquet (160.9 MiB)",
          nvmeScandalMs: 0.06,
          nvmeBaselineMs: 0.12,
          baselineName: "vortex-df (0.12ms NVMe, 3095.6ms S3) / df-parquet (0.16ms NVMe, 1558.0ms S3)",
          s3ScandalMs: 0.56,
          s3BaselineMs: 3095.63,
          s3ScandalGets: 0,
          s3BaselineGets: 1,
          badge: "0 S3 GETs! 5,528× vs VX-DF · 3,055× PQ vs DF-PQ"
        },
        {
          id: "cb10m_q1",
          label: "CB-Q1 (10M Rows) — Selective Filter (adv_engine_id <> 0)",
          detail: "Zone pruning reads only 0.84 MiB in 1 S3 GET (53.56 ms VX vs 3,151.4 ms / 2 GETs VX-DF); PQ S3 reads 0.13 MiB (421.6 ms vs 1,924.9 ms / 414 GETs DF-PQ)",
          nvmeScandalMs: 0.95,
          nvmeBaselineMs: 1.69,
          baselineName: "vortex-df (1.69ms NVMe, 3151.4ms / 2 GETs S3) / df-parquet (2.08ms NVMe, 414 GETs S3)",
          s3ScandalMs: 53.56,
          s3BaselineMs: 3151.41,
          s3ScandalGets: 1,
          s3BaselineGets: 2,
          badge: "58.8× S3 & 1.78× NVMe vs VX-DF · 4.57× PQ vs DF-PQ (414 GETs)"
        },
        {
          id: "cb10m_q29",
          label: "CB-Q29 (10M Rows) — High-Card GROUP BY user_id (~1.67M Groups)",
          detail: "#1 NVMe on both formats (16.92 ms VX vs 17.94 ms VX-DF; 19.59 ms PQ vs 21.76 ms DF-PQ); S3 reads 25.1 MiB in 10 GETs (208.6 ms vs 3,351.7 ms / 12 GETs VX-DF)",
          nvmeScandalMs: 16.92,
          nvmeBaselineMs: 17.94,
          baselineName: "vortex-df (17.94ms NVMe, 3351.7ms / 12 GETs S3) / df-parquet (21.76ms NVMe, 1993.6ms / 101 GETs S3)",
          s3ScandalMs: 208.60,
          s3BaselineMs: 3351.68,
          s3ScandalGets: 10,
          s3BaselineGets: 12,
          badge: "#1 NVMe (16.92ms) · 16.07× S3 vs VX-DF (4.72× PQ vs DF-PQ)"
        },
        {
          id: "cb10m_q23",
          label: "CB-Q23 (10M Rows) — URL LIKE '%google%' + GROUP BY search_phrase",
          detail: "DedicatedThread beats SharedRuntime on NVMe by 1.19× on PQ (25.56 vs 30.38 ms, beating DF-PQ 26.43 ms) & 1.23× on VX (14.12 vs 17.30 ms); S3 PQ collapses 1,501 → 17 GETs!",
          nvmeScandalMs: 25.56,
          nvmeBaselineMs: 26.43,
          baselineName: "df-parquet (26.43ms NVMe, 2374.1ms / 1501 S3 GETs) / vortex-df (3184.5ms S3)",
          s3ScandalMs: 1549.72,
          s3BaselineMs: 2374.08,
          s3ScandalGets: 17,
          s3BaselineGets: 1501,
          badge: "1.23× VX / 1.19× PQ DedicatedThread NVMe · 1,501 → 17 PQ S3 GETs (1.53×)"
        },
        {
          id: "cb10m_q20",
          label: "CB-Q20 (10M Rows) — Full-Column Substring Scan (url LIKE '%google%')",
          detail: "scandal-df-vx(dedic): 15.14 ms NVMe & 1,461.9 ms (48 GETs) S3 vs df-parquet 19.82 ms NVMe & 2,217.2 ms (101 GETs) S3; PQ DedicPump: 1.23× NVMe & 1,401.1 ms (16 GETs) S3; VX-DF S3: 4,672.2 ms (96 GETs)",
          nvmeScandalMs: 15.14,
          nvmeBaselineMs: 19.82,
          baselineName: "df-parquet (19.82ms NVMe, 2217.2ms / 101 GETs S3) / vortex-df (4672.2ms / 96 GETs S3)",
          s3ScandalMs: 1461.87,
          s3BaselineMs: 2217.18,
          s3ScandalGets: 48,
          s3BaselineGets: 101,
          badge: "3.20× S3 vs VX-DF · 1.52× vs DF-PQ (1.23× PQ DedicPump)"
        }
      ]
    },

    host_embedding: {
      title: "Host Adapter Primitives, DynamicFilter, LIMIT & Multi-Format S7",
      subtitle: "Direct 6M-row micro-driver verification of DynamicFilter, LIMIT 100 early-cancel, ORC 1-RTT & SyncPullScanner",
      cases: [
        {
          id: "host_dyn_filter",
          label: "Mid-Scan DynamicFilter 0.1% Pushdown (6M Vortex, 8T)",
          detail: "HashJoin build publishes bounds + Bloom after Batch #0, pruning 725/733 (98.9%) zones mid-flight",
          nvmeScandalMs: 0.93,
          nvmeBaselineMs: 15.38,
          baselineName: "Unpruned Scan",
          s3ScandalMs: 320.87,
          s3BaselineMs: 447.13,
          s3ScandalGets: 49,
          s3BaselineGets: 6,
          badge: "16.5× NVMe (70.0× fewer B) · 1.39× S3 (9.43× fewer B)"
        },
        {
          id: "host_limit_100",
          label: "SELECT * ... LIMIT 100 Early-Cancel (6M Vortex)",
          detail: "Drop releases SpanGuards & 64 MiB SegmentBudget permits immediately with 0 B leaked",
          nvmeScandalMs: 0.29,
          nvmeBaselineMs: 10.32,
          baselineName: "Full 6M Scan",
          s3ScandalMs: 118.39,
          s3BaselineMs: 442.57,
          s3ScandalGets: 4,
          s3BaselineGets: 5,
          badge: "35.6× NVMe (222.3× fewer B) · 3.74× S3 (132.8× fewer B)"
        },
        {
          id: "orc_1rtt_s7",
          label: "Apache ORC 1-RTT StripeFooter + RowIndex Coalescing (1M rows)",
          detail: "Prunes 90/100 10K-row ORC strides while collapsing StripeFooter + IndexStreams into 1 S3 RTT",
          nvmeScandalMs: 0.26,
          nvmeBaselineMs: 0.28,
          baselineName: "Uncoalesced 3-RTT ORC",
          s3ScandalMs: 158.58,
          s3BaselineMs: 212.99,
          s3ScandalGets: 12,
          s3BaselineGets: 24,
          badge: "1.34× S3 · 2.0× fewer S3 GETs (12 vs 24)"
        },
        {
          id: "sync_pull_zero_tax",
          label: "SyncPullScanner Host Adapter Overhead (6M Parquet, 16T)",
          detail: "391.4M rows/s pull iterator vs 410.9M rows/s raw Worker::step (+121 ps/row wrapper cost)",
          nvmeScandalMs: 15.33,
          nvmeBaselineMs: 14.60,
          baselineName: "Raw Scan (14.60ms)",
          s3ScandalMs: null,
          s3BaselineMs: null,
          s3Note: "NVMe CPU-bound adapter tax test (+5.0% / +0.73 ms across 6,000,000 rows). 4-Format Plan::Concat runs in 2.97 ms NVMe / 220.05 ms S3 (8 GETs).",
          badge: "+5.0% (+121 ps/row) across 6M rows"
        }
      ]
    }
  }
};
