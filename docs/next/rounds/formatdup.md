# Shared format work

Production lines in files touched by each commit, excluding tests, from d20d1447a.

- Parquet 2494 → 2479. One footer recipe per field, including the group view.
  Flat and nested use the same keyed offset and column indexes. The warm list
  test reads only its data page. Whole flat chunks already keyed the dictionary
  page but did not hold the entries across the concat. The Arrow reader needs
  the encoded prefix, now keyed separately. A single physical leaf also keys
  its struct anchor. Multi-leaf anchors can have different projections.
- Vortex 513 → 512. One pass over footer statistics supplies sort and zone
  evidence. The parsed file owns the lazy zone values. Zoned segments share
  bytes since decoding also depends on the layout tree and session.
- Lance 2236 → 2216. One column lookup supplies missing fragment counts too.
  Share metadata, mini indexes and dictionaries, full zip index bytes and
  external constants. Flat and nested pages use the same chunk conversion,
  record parser and constant level reader. Flat runs can skip records while
  nested parents still need the levels. Inline constants live in metadata.
- Tables 2689 → 2680. Both compile the same delete-count plan from
  crates/delete_flags.rs. RowSet estimates the retained representation,
  including serialized size as an approximation for Roaring.

The store holds physical inputs. Casts, dictionary views, zone conversions,
Lance Parts and Iceberg delete indexes containing plans stay local. Table file
names are immutable within their dataset. Enumerating objects at the root
would defeat lazy fragment lookup. No change to open_apart or levels.

Against d20d1447a, ab.py with compare --engines cursor --partitions 1 on
both sides. C21 on dq10.parquet (--reps 2) took 1.008× CPU, 166 reads and
149,868,703 bytes. SUM(s.a) WHERE i % 97 = 1 on 1,048,576 nested rows
(--reps 30) took 0.992× CPU, 17 reads and 4,436,959 bytes. Both kept the
same I/O and matched DataFusion. The nested rounds ranged from 0.969 to
1.110, so this does not establish a speedup.

Targeted tests passed for all four formats. Both differential generators
passed seeds 0 through 1999 under the fuzz profile. No full suites.
