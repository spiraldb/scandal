# Vortex layouts at f76caba

All eight default layout IDs have a binding. Struct fields and chunked
tables are lazy. Indexed and legacy statistics forward child zero. Zoned
columns can use flat or chunked statistics, other statistics can be skipped.
Flat holds serialized arrays. Dict supplies codes and values. List supplies
shared boundaries, elements and optional validity.

The separate vortex.listview layout needs a plugin in the opening session,
as in Scandal's list_pack fixture. The pinned revision has a ListView array
encoding but no such layout plugin. Its four slots are elements, offsets,
sizes and optional validity. Selection takes the union of live ranges,
leaving bridging to the read queue. Repeated elements return in parent
order. Validity alone serves null tests and counts. Neither shredded list
path has a sizes-only projection for length.

ArraySession, register_default_encodings and BtrBlocks CompressionSession
agree for the host builds. SerializedArray decodes canonical and nested
arrays, constants, chunks, masks, widening, dictionaries, run ends, sparse,
patched, sequence, byte bool, zigzag, FastLanes bit packing, FoR, delta and
RLE, ALP and ALPRD, decimal byte parts, datetime parts, FSST, OnPair, Pco
and feature-enabled Zstd and ZstdBuffers. No default writer codec is
excluded by Next. An unknown slicing cost requires the whole block.

Limits concern layout combinations. A flat struct needs shared field and
validity extraction (about 100 lines). A dictionary of structs needs codes
distributed over fields and validity (about 100). Shredded lists as dictionary
entries need whole-list materialisation (about 80). The dictionary writer
only picks scalar types. A non-struct root needs a table schema convention.

Indexed and view files match Vortex at 0, 0.1, 50, 99.9 and 100 percent.
The view oracle reads an equivalent ordinary list file. Neither host
ships the plugin. Both hosts agree with their readers on Indexed
(500 rows, 428 valid lists, 1,068 elements). Five file tests, two view
mapping tests and 2,000 generated Vortex cases passed.

DuckDB Vortex, eight workers, ab.py against c1cc1ddc4, answers equal.
C6 and T6 CPU ratios were 1.029 and 0.960 cold, 0.971 and 1.022 in a
20-repeat pair. Wall ratios were 1.056 and 0.960 cold, 0.983 and 1.025
warm. C6 read 109 ranges cold on both sides and none warm.
