// Scandal Interactive Visual Architecture Explainer — Structured Dataset
// Works identically on file:// and GitHub Pages (classic script, zero external dependencies).
// Drop-in Wave 6 DataFusion TPC-H / ClickBench SQL numbers under `datafusion_sql.cases` below.

window.SCANDAL_EXPLAINER_DATA = {
  meta: {
    hardware: "Apple M5 Max · macOS · Rust 2024",
    updated: "2026-12-04",
    s3Profile: "In-process ThrottledObjectStore (50 ms TTFB, 100 MiB/s BDP-primed link, TCP reset fault injection)"
  },

  // Section 1: S x F x E -> S + F + E Architecture Matrix
  storages: [
    {
      id: "s3",
      name: "Cloud Object Store",
      badge: "50 ms TTFB · 1 MiB Coalesce",
      color: "#0284c7",
      driver: "HostIoDriver::execute_read (ObjectStore)",
      details: "High-latency S3 / GCS / Azure Blob endpoints: passive IoIntent::Announce + 1 MiB–16 MiB bidirectional coalescing collapses thousands of small column GETs into 1–18 waves."
    },
    {
      id: "nvme",
      name: "Local NVMe",
      badge: "pread / io_uring · Sub-ms",
      color: "#059669",
      driver: "LocalFileDriver::execute_read_sync (128 KiB / 2 MiB)",
      details: "Sub-millisecond local NVMe storage: supports zero-hop inline synchronous pread or DedicatedThread IoPump offload when host Tokio workers saturate joins and shuffles."
    },
    {
      id: "smgr",
      name: "Postgres Block Storage (SMGR)",
      badge: "8 KiB Relation Blocks",
      color: "#7c3aed",
      driver: "Custom HostIoDriver (pg_mooncake-style)",
      details: "Non-linear 8 KiB Postgres relation blocks via custom HostIoDriver: enables pg_mooncake-style Vortex segments stored inside Postgres block storage while sharing the same sans-IO scheduler."
    },
    {
      id: "kv",
      name: "Key/Value & Edge Caches",
      badge: "RAM / NVMe / Distributed KV",
      color: "#d97706",
      driver: "S3FifoCache + ProbeRouter (32 KiB Point Probe)",
      details: "RAM, local NVMe block caches, and distributed KV stores for Probe::Random hot tiers: S3FifoCache hits 99.7% warm rate (0.78 ms vs 53.81 ms S3 p50 = 69.0×) under 8.4 MiB > 6 MiB cold scan bursts, and 16-node ProbeRouter (1.25× bounded JumpHash) sustains 92.7% warm hits with 3.75× fewer S3 GETs than Round-Robin."
    }
  ],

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
    }
  ],

  hosts: [
    {
      id: "datafusion",
      name: "Apache DataFusion 56",
      badge: "Async Stream + SharedIoPump",
      color: "#ea580c",
      adapter: "ScandalExec → PartitionStream + SharedIoPump",
      ioModel: "Multi-partition MorselRunner shares ONE SegmentBudget & IoScheduler across 16 SendableRecordBatchStream partitions: 22/22 TPC-H SF=1.0 Cloud S3 double clean sweep (7.45 s Vortex / 11.49 s Parquet vs 24.03 s vortex-df / 36.81 s df-parquet — 100× fewer S3 GETs: 21,380 → 214, 5.65× / 3.46× geomean, up to 13.17× on Q15) + 5/5 10M-row ClickBench S3 sweep (up to 58.8× on CB-Q1, 16.07× on CB-Q29); DedicatedThread beats df-parquet overall on NVMe (675.3 vs 684.9 ms across 22 queries).",
      pushdown: "PhysicalExpr → Scandal Conjunct + DynamicFilterSyncHook (mid-scan HashJoin bounds & HashTableLookupExpr → DynamicBloom pushdown, pruning 3,278 Vortex zones & 510 Parquet RowGroups across TPC-H) + Arrow BatchAdapter."
    },
    {
      id: "duckdb",
      name: "DuckDB / Velox Style",
      badge: "Morsel-Driven Sync Pull",
      color: "#ca8a04",
      adapter: "SyncPullScanner + HostIoDriver::execute_read_sync",
      ioModel: "Caller-owned worker threads call next_batch() synchronously with explicit now_ns; zero background Tokio runtime, zero thread spawns (+5.0% / 121 ps/row wrapper overhead on 6M Parquet rows). Real DuckDB v1.5.2 VTab (scandal_vortex) beats native read_parquet on 7-col TPC-H Q1 (19.34 vs 20.69 ms) and Wide 2-col proj (2.88 vs 3.14 ms).",
      pushdown: "Property-driven AggregateFn (CountStar, MinMax, SumFixedWidth) resolves 0-I/O zone aggregates when RowSpace::Dense && null_count == 0 && deletes == None."
    },
    {
      id: "postgres",
      name: "PostgreSQL Host",
      badge: "Block-Backed & Sparse TIDs",
      color: "#0284c7",
      adapter: "SyncPullScanner + RowSpace::Sparse / pg_mooncake-style Vortex",
      ioModel: "Models Postgres block storage (SMGR) and sparse TID domains (RowSpace::Sparse { domain_end, stride: 225 }) cleanly: future pg_mooncake-style extensions can store Vortex segments directly inside Postgres pages while sharing the same sans-IO scheduler and visibility-map DeleteSource.",
      pushdown: "Enforces Invariant R8 (0-I/O COUNT(*) statically rejected on Sparse domains even when VisibilityMap::all_visible == true) alongside BRIN zone pruning."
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

    drivers_phase2: {
      title: "Probe::Random · S3-FIFO · ProbeRouter",
      subtitle: "6M-row lineitem_sf1_orderkey point serving under 8.4 MiB > 6 MiB cold scan bursts, 1/4/16-node ProbeRouter bounded JumpHash (92.7% warm hit, 1.25× load cap, 3.75× fewer GETs) & Exclude anti-join",
      cases: [
        {
          id: "probe_random_vx_p50",
          label: "Probe::Random + S3FifoCache Warm p50 — Vortex (1,000 _row_ids)",
          detail: "6 MiB S3FifoCache (10% Small / 90% Main) + 2 MiB Pinned survives 8.4 MiB cold scan bursts: 99.7% warm hit rate, 8.76 vs 20.64 MiB read",
          nvmeScandalMs: 0.43,
          nvmeBaselineMs: 0.42,
          baselineName: "Uncached-Probe (0.42ms NVMe, 53.81ms / 450 GETs S3)",
          s3ScandalMs: 0.78,
          s3BaselineMs: 53.81,
          s3ScandalGets: 149,
          s3BaselineGets: 450,
          badge: "0.78 vs 53.81 ms S3 p50 (69.0× · 99.7% warm hit)"
        },
        {
          id: "probe_random_pq_p50",
          label: "Probe::Random + S3FifoCache Warm p50 — Parquet (1,000 _row_ids)",
          detail: "CacheTier::Pinned retains Parquet dictionary pages across waves: 98.6% warm hit rate under cold scan pollution (13.43 vs 28.84 MiB read; 7.50× vs 10× Full Scan)",
          nvmeScandalMs: 1.87,
          nvmeBaselineMs: 2.48,
          baselineName: "Uncached-Probe (2.48ms NVMe, 55.52ms / 829 GETs S3)",
          s3ScandalMs: 2.83,
          s3BaselineMs: 55.52,
          s3ScandalGets: 361,
          s3BaselineGets: 829,
          badge: "2.83 vs 55.52 ms S3 p50 (19.6× · 98.6% warm hit)"
        },
        {
          id: "probe_random_10wave_cluster",
          label: "10-Wave Zipf Point Serving + 16-Node ProbeRouter Affinity (6M Vortex)",
          detail: "10×1,000 lookups w/ 2 cold-burst waves (8.76 vs 236.96 MiB NVMe); 16-node ProbeRouter bounded 1.25× caps 18% hot-key skew at 1.25× (vs 3.64× strict JumpHash) w/ 92.7% warm hits & 1,246 vs 4,676 GETs (3.75× fewer)",
          nvmeScandalMs: 11.61,
          nvmeBaselineMs: 127.54,
          baselineName: "10x-FullScan (127.54ms NVMe, 1278.23ms / 20 GETs S3)",
          s3ScandalMs: 227.84,
          s3BaselineMs: 1278.23,
          s3ScandalGets: 149,
          s3BaselineGets: 20,
          badge: "10.99× NVMe · 5.61× S3 · 16N Router: 92.7% hit & 3.75× fewer GETs"
        },
        {
          id: "probe_sorted_exclude_pq",
          label: "Probe::Sorted MatchMode::Exclude Anti-Join 0.01% (5.999M / 6M Rows)",
          detail: "Skips 99.2% of l_orderkey blocks (774/780 Parquet pages, 727/733 Vortex zones) with 0 disjoint-zone key I/O; Vortex Exclude S3: 232.02 ms in 4 GETs (6.33 MiB)",
          nvmeScandalMs: 7.02,
          nvmeBaselineMs: 37.08,
          baselineName: "Full-Scan-8T (37.08ms NVMe, 317.76ms / 5 GETs S3)",
          s3ScandalMs: 274.03,
          s3BaselineMs: 317.76,
          s3ScandalGets: 12,
          s3BaselineGets: 5,
          badge: "99.2% Key Blocks Skipped (6/733 VX · 6/780 PQ) · 5.28× NVMe"
        }
      ]
    },

    datafusion_sql: {
      title: "DataFusion 56 SQL — Full 22/22 TPC-H SF=1.0 Double Clean Sweep (100× Fewer S3 GETs)",
      subtitle: "All 22/22 TPC-H queries won on S3 by BOTH Scandal-Vortex (7.45 s, 214 GETs, 455.6 MiB) & Scandal-Parquet (11.49 s, 237 GETs) vs vortex-df (24.03 s, 494 GETs) & df-parquet (36.81 s, 21,380 GETs) — 5.65× / 3.46× S3 geomean; PQ DedicatedThread beats df-parquet overall on NVMe (675.3 vs 684.9 ms)",
      cases: [
        {
          id: "df_tpch_q15",
          label: "TPC-H Q15 — Top Supplier Revenue CTE (WITH revenue0, SF=1.0)",
          detail: "2-ref CTE scan coalesced & zone-pruned: PQ S3 172.58 ms (3 GETs, 13.5 MiB) vs 2,272.7 ms DF-PQ (422 GETs) & 1,667.6 ms VX-DF (155.7 MiB); VX #1 NVMe at 6.52 ms (1.49× vs VX-DF 9.71 ms, 4.07× vs DF-PQ)",
          nvmeScandalMs: 12.06,
          nvmeBaselineMs: 26.52,
          baselineName: "df-parquet (26.52ms NVMe, 2272.73ms / 422 GETs S3) · VX #1 NVMe: 6.52ms",
          s3ScandalMs: 172.58,
          s3BaselineMs: 2272.73,
          s3ScandalGets: 3,
          s3BaselineGets: 422,
          badge: "13.17× S3 vs DF-PQ (9.66× vs VX-DF) · #1 NVMe (6.52ms VX)"
        },
        {
          id: "df_tpch_q21",
          label: "TPC-H Q21 — Suppliers Keeping Orders Waiting (EXISTS + NOT EXISTS, SF=1.0)",
          detail: "4-way lineitem self-join prunes 756 Vortex zones & 104 Parquet RGs dynamically: S3 654.75 ms VX (22 GETs, 69.3 MiB) vs 2,916.9 ms VX-DF (296.6 MiB) & 3,522.2 ms DF-PQ (2,957 GETs)",
          nvmeScandalMs: 50.61,
          nvmeBaselineMs: 43.23,
          baselineName: "df-parquet (43.23ms NVMe, 3522.20ms / 2957 GETs S3) · vortex-df S3: 2916.87ms",
          s3ScandalMs: 654.75,
          s3BaselineMs: 3522.20,
          s3ScandalGets: 22,
          s3BaselineGets: 2957,
          badge: "5.38× S3 vs DF-PQ (4.45× vs VX-DF) · 2,957 → 22 GETs (756 dyn zones)"
        },
        {
          id: "df_tpch_q17",
          label: "TPC-H Q17 — Small-Quantity-Order Revenue (Correlated AVG Subquery, SF=1.0)",
          detail: "Self-join over 6M lineitem rows collapses 2,557 DF-PQ S3 GETs → 16 GETs (47.3 MiB vs 204.3 MiB DF-PQ / 210.8 MiB VX-DF); beats DF-PQ on NVMe (30.62 vs 36.64 ms)",
          nvmeScandalMs: 30.62,
          nvmeBaselineMs: 36.64,
          baselineName: "df-parquet (36.64ms NVMe, 2930.04ms / 2557 GETs S3) · vortex-df S3: 2060.97ms",
          s3ScandalMs: 425.50,
          s3BaselineMs: 2930.04,
          s3ScandalGets: 16,
          s3BaselineGets: 2557,
          badge: "6.89× S3 vs DF-PQ (4.85× vs VX-DF) · 2,557 → 16 GETs (160× fewer)"
        },
        {
          id: "df_tpch_q18",
          label: "TPC-H Q18 — Large-Volume Customer Semi-Join (HAVING SUM > 300, SF=1.0)",
          detail: "Scandal-Vortex reads 36.8 MiB in 14 S3 GETs (324.97 ms) vs 2,077.7 ms VX-DF (211.1 MiB) & 2,607.6 ms DF-PQ (258 GETs); both PQ (71.16 ms) & VX (69.83 ms) beat DF-PQ (101.89 ms) on NVMe",
          nvmeScandalMs: 69.83,
          nvmeBaselineMs: 101.89,
          baselineName: "df-parquet (101.89ms NVMe, 2607.55ms / 258 GETs S3) · vortex-df S3: 2077.73ms",
          s3ScandalMs: 324.97,
          s3BaselineMs: 2607.55,
          s3ScandalGets: 14,
          s3BaselineGets: 258,
          badge: "8.02× S3 vs DF-PQ (6.39× vs VX-DF) · 1.46× NVMe vs DF-PQ"
        },
        {
          id: "df_tpch_q2_q16_q20",
          label: "TPC-H Q2 (Min-Cost Supplier), Q16 (NOT IN) & Q20 (Forest Nested IN)",
          detail: "Q2 PQ: 170.16 ms S3 (9 vs 632 GETs = 9.46×) & 16.72 ms Dedic NVMe (1.39× vs DF-PQ); Q16 S3: 116.3 ms (9.57×, 3 vs 218 GETs); Q20: #1 NVMe (12.19 ms VX = 1.37× vs VX-DF) & 7.59× S3 (239.7 ms PQ)",
          nvmeScandalMs: 18.30,
          nvmeBaselineMs: 23.17,
          baselineName: "df-parquet (23.17ms NVMe, 1609.73ms / 632 GETs S3) · vortex-df S3: 544.84ms",
          s3ScandalMs: 170.16,
          s3BaselineMs: 1609.73,
          s3ScandalGets: 9,
          s3BaselineGets: 632,
          badge: "Q2: 9.46× S3 (632 → 9 GETs) · Q16: 9.57× S3 · Q20: #1 NVMe & 7.59× S3"
        },
        {
          id: "df_tpch_q10_q4",
          label: "TPC-H Q10 (4-Way Join LIMIT 20) & Q4 (EXISTS) — 703 Dyn Zones Pruned",
          detail: "Q10 #1 NVMe at 16.59 ms VX (1.79× vs VX-DF 29.75 ms, 2.79× vs DF-PQ 46.32 ms) & 338.6 ms S3 (4.10×); Q4 #1 NVMe at 6.62 ms VX (vs 7.78 ms VX-DF) & 214.56 ms S3 (4.97×, 5 vs 68 GETs)",
          nvmeScandalMs: 16.84,
          nvmeBaselineMs: 46.32,
          baselineName: "df-parquet (46.32ms NVMe, 1388.16ms / 295 GETs S3) · vortex-df: 29.75ms NVMe, 1033.11ms S3",
          s3ScandalMs: 338.61,
          s3BaselineMs: 1388.16,
          s3ScandalGets: 8,
          s3BaselineGets: 295,
          badge: "Q10: #1 NVMe (1.79× vs VX-DF) & 4.10× S3 · Q4: #1 NVMe & 4.97× S3"
        },
        {
          id: "df_tpch_q9_q19",
          label: "TPC-H Q9 (6-Table DynamicBloom) & Q19 (3-Branch OR) — 380× GET Collapse",
          detail: "Q9 PQ beats DF-PQ on NVMe (64.89 vs 67.59 ms) & collapses 4,103 → 13 S3 GETs (724.0 ms VX = 3.29×); Q19 collapses 3,875 → 10 S3 GETs (313.3 ms VX = 7.70× vs DF-PQ, 2.71× vs VX-DF)",
          nvmeScandalMs: 64.89,
          nvmeBaselineMs: 67.59,
          baselineName: "df-parquet (67.59ms NVMe, 2383.91ms / 4103 GETs S3) · vortex-df S3: 1655.20ms",
          s3ScandalMs: 798.87,
          s3BaselineMs: 2383.91,
          s3ScandalGets: 13,
          s3BaselineGets: 4103,
          badge: "Q9: 4,103 → 13 GETs (PQ NVMe win) · Q19: 3,875 → 10 GETs (7.70× S3)"
        },
        {
          id: "df_tpch_q14_q6_q11",
          label: "TPC-H Q14 (PROMO% Join), Q6 (Selective Scan) & Q11 (HAVING Subquery)",
          detail: "Q14 PQ: 121.48 ms S3 (2 vs 187 GETs = 11.86×) & 7.15 vs 19.15 ms NVMe (2.68×); Q6 PQ S3: 111.68 ms (1 vs 405 GETs = 11.77×); Q11 VX: #1 NVMe (5.91 vs 8.87 ms = 1.50×) & 3.39× S3",
          nvmeScandalMs: 7.15,
          nvmeBaselineMs: 19.15,
          baselineName: "df-parquet (19.15ms NVMe, 1440.32ms / 187 GETs S3) · vortex-df S3: 842.39ms",
          s3ScandalMs: 121.48,
          s3BaselineMs: 1440.32,
          s3ScandalGets: 2,
          s3BaselineGets: 187,
          badge: "Q14: 11.86× S3 & 2.68× PQ NVMe · Q6: 11.77× S3 · Q11: #1 NVMe (1.50×)"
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
