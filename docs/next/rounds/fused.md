# Fused sums

Joined5 (c0767b8c) DataFusion T1 Parquet at one took 11,375 M new-core scan
instructions, 6,182 M in DecimalMath. The first engine gives the group kernel
bound expressions on original inputs. The new core used to evaluate each argument.
Both use Slots::fused, including one run for scalar decimal sums. It computes
price × (1 − discount) once per 512-row block. Bounds on intermediates and
group prefixes prove i64 or i128 safe, including precision-39 carriers. Nulls and
unproved ranges keep ordinary accumulation. Export uses the host partial schema.
Reducing code pages together cut T1 output from 252,840 to 42,140 bytes.
Combining sum proofs within required pages cut DU V C2 at eight from 1,099 to 104 partials.

SF1 TPC-H, 100 ClickBench files (C zero-based). DF DataFusion, DU DuckDB,
P Parquet, V Vortex. Pairs are first engine / new core (new / owner).
CPU and wall are query ms, medians of three paired rounds after warmup under
quiet.sh, Ohm release without LTO, 16 CGUs, glibc mmap/trim 10^9/10^11.
Ir is millions of guest instructions in scan steps on separate Valgrind runs,
one per arm except medians of three for eight-partition P T and V C.
A local VEX counter tracked each thread (11,373 M vs Callgrind 11,375 M on base).
Scheduling can differ under instrumentation. V C2 was rerun after the last proof change.
All answers agreed, including serial1/2 at both widths. Core and group kernel
tests passed (621 and 65, one ignored each), including 48 randomized arithmetic
comparisons with both scans. All 2,000 generated cases passed in 6,250 executions.

```
Host File SQL   CPU 1       Wall 1       Ir 1         CPU 8       Wall 8       Ir 8
DF   P    T1    393/432      372/433      2554/2581    578/633      80/101       2579/2647
DF   P    T6    226/246      205/249      1254/1277    315/381      43/66        1275/1364
DF   P    T14   297/299      272/274      1712/1741    419/446      62/68        1735/1798
DF   P    T19   332/358      303/328      1866/1972    461/602      70/92        1923/2227
DF   P    C2    1003/1120    936/1088     5399/5437    1179/1417    255/323      5436/5476
DF   P    C3    746/769      649/759      3411/3439    964/972      205/238      3419/3467
DF   P    C29   742/775      690/771      3419/3445    925/910      226/228      3426/3479
DF   V    T1    275/284      263/262      1547/1555    308/381      293/84       1547/1532
DF   V    T6    67/52        56/41        282/203      108/62       19/42        235/196
DF   V    T14   74/57        58/41        126/68       130/105      26/27        139/70
DF   V    T19   75/77        60/61        277/176      100/103      25/30        286/214
DF   V    C2    502/402      465/385      2810/2433    647/509      139/138      2840/2621
DF   V    C3    676/618      576/559      1916/1869    818/917      139/175      1921/1904
DF   V    C29   338/286      311/272      1714/1576    490/389      119/116      1717/1636
DU   P    T1    410/439      410/431      2544/2572    511/613      73/98        2560/2657
DU   P    T6    216/253      216/250      1287/1275    273/394      40/62        1278/1370
DU   P    T14   296/317      296/292      1695/1691    353/502      60/79        1701/1795
DU   P    T19   323/398      323/366      1787/1925    387/664      65/101       1807/2253
DU   P    C2    929/1109     898/1067     4850/5056    1036/1485    215/280      4856/5066
DU   P    C3    678/743      648/705      2928/2972    801/1046     194/220      2936/3026
DU   P    C29   749/807      720/768      3419/3460    872/1057     209/241      3420/3485
DU   V    T1    289/290      289/289      1540/1559    365/427      326/76       1540/1539
DU   V    T6    72/66        72/65        260/200      90/85        18/46        272/197
DU   V    T14   58/70        58/63        103/75       81/124       21/29        103/77
DU   V    T19   66/108       66/107       226/181      85/156       25/37        261/203
DU   V    C2    434/359      404/326      2269/1898    613/572      134/130      2273/2148
DU   V    C3    625/723      594/692      1436/1399    700/995      133/177      1441/1463
DU   V    C29   379/326      349/296      1722/1580    425/451      112/122      1725/1648
```

54/56 pairs met Ir ≤ 110%. Both misses were Parquet T19 at eight, DF +15.8%
and DU +24.7%. T14 and T19 aggregate after a join. T19 handed DU 128,856
vs 808 rows and DF 381 vs 46 MB. Pricing dictionary crossings did not fix it.

## Joined6
Only through limits scalar coverage. Two fused tests now require a single partial
across a certified suffix and still verify that the third page stays unopened.
Mixed proofs use their own residual rows. Whole inputs keep fused accumulation.
Dropped the COUNT override. DU V C2 at eight without/with it took 119/121 ms,
512/523 CPU ms and 102/101 partials. All within 5%. DU P T1 scan Ir at one was 2543/2566 M.
Same setup as above, three quiet.sh pairs per cell. Wall ratios (owner/first)
in T1 T6 T14 C2 order at one then eight, with = for differences under 5%.
DF P  1.11 2.07 = 1.13  / 1.18 1.62 1.15 1.23
DU P  = 1.92 = 1.16     / 1.37 1.76 1.30 1.30
DF V  = 0.73 0.73 0.83  / 0.27 = 1.11 0.91
DU V  1.06 = = 0.79     / 0.20 1.16 1.29 =
All answers matched including 60 serial checks. Core 637, group 65, generated 6250 passed.
V8 partial medians over three sessions missed exact targets (DF/DU T6 12/11, C2 126/101). Separate joined6 → merge pairs gave T6 12/10 → 12/12 and C2 125/101 → 134/101.
