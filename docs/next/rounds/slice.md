# Cutting an opened leaf

Merge 43a4e82a joins f1e020c6 and e650e7e4. It asks for every certain input
together. A guarded code page can ride as an offer but cannot open before
the verdict. Planner 579, reviews 6 + 2 and core 144 passed.

## Predictions before measuring

At one worker the seven-column SF1 Vortex projection should lose most of
its 61 extra requests for a few hundred bytes. Parquet should change little.
Q1 still has a guard wave. The simulated store can pay for more padding,
but the last parallel GET may still determine wall time.

For the default Vortex files I expect little benefit from cutting after
opening. Common chunk ends already supply workers and a run can keep its
arrays encoded. At 32 workers a tail with few chunks might improve wall
at the expense of CPU.

## Requests

The cap is one worker's queued bytes or one slot's share of a flight.
A gap must cost less than a request at the observed rate and completion
spacing. Spare slots keep regions independent. Using the mean wait and
spacing alone made remote Vortex slower by allowing oversized requests.

Three alternating quiet.sh pairs, medians. Each pair is merge / 8d24b2cd.
Seven projects fields 4–10 of SF1. Q1 filters shipdate through day 10471
and emits 4–9. The simulated 64-slot store uses seven, SF10 parts 00–02,
the remote prior and 1% slow GETs. Rows agreed at 6001215, 5916591 and
11248749 respectively. V is Vortex, P Parquet, R remote.

|Scan|Workers|Reads|Bytes|Wall ms|
|---|---:|---:|---:|---:|
|P full|1|49/49|177401634/177401634|954.4/952.8|
|P full|8|49/49|177401634/177401634|161.1/161.9|
|P full|32|49/49|177401634/177401634|142.1/141.3|
|V full|1|609/490|155493208/155493684|148.0/148.5|
|V full|8|569/568|155493368/155493372|53.5/53.8|
|V full|32|573/583|155493408/155493312|50.7/50.8|
|P q1|1|60/60|52233545/52233545|294.2/297.7|
|P q1|8|150/125|52239832/52237577|60.0/57.6|
|P q1|32|118/142|52238423/52239629|52.9/51.4|
|P seven|1|49/49|52232705/52232705|219.4/220.1|
|P seven|8|49/49|52232705/52232705|44.8/43.4|
|P seven|32|49/49|52232705/52232705|39.4/40.9|
|V q1|1|200/153|39801532/39801720|72.9/64.4|
|V q1|8|199/130|39801532/39801808|15.9/15.4|
|V q1|32|199/197|39801532/39801540|16.4/16.0|
|V seven|1|200/136|39801532/39801788|51.7/67.1|
|V seven|8|200/178|39801532/39801620|19.0/19.9|
|V seven|32|196/196|39801548/39801548|19.7/19.0|
|RP seven|1|96/96|78276386/78276386|4182.8/4162.6|
|RP seven|8|96/96|78276386/78276386|4166.0/4169.3|
|RP seven|32|96/96|78276386/78276386|4094.4/4091.4|
|RV seven|1|59/51|74805476/74805504|395.7/538.8|
|RV seven|8|51/59|74805504/74805472|382.1/379.3|
|RV seven|32|84/71|74805384/74805424|332.1/333.0|

One-worker Vortex seven lost overlap. The scan released four runs instead
of eight as the observed trip changed. Q1 improved. Remote V1 was slower
with the outliers (380/566/539 ms after, 396/538/368 before). Request
order affects which GET has the extra delay.

## What a leaf knows

`Cuts` replaces the boolean. The pin is f76caba. Slices that take views,
search for runs or delegate to children can cut anywhere if the children
can. Zstd uses frame sizes divided by primitive width (legacy counts can
be stale), or stored value counts for strings. Pco uses page counts.
Inline and opened trees use the same reader. Unknown encodings, Zstd
buffers, untranslatable child coordinates and omitted nulls with no row
map get the conservative whole price. Nothing reads a segment to ask.

For each touched unit the ledger replaces selected rows with unpacked
rows. Only empty selections avoid that part of CPU. With a single row
any rejection suffices. Cold estimates assume independent rejections
until a batch supplies the observed empty rate.

## Between open and decode

The trial (17c52dfc then 88a9ad2f) used existing open subscriptions for
a covered projection when a handoff could pay. The owner retried division
on wake. No idle workers meant one turn to declare opens and decodes.

Checked 524288 consecutive i64s per column. Zstd and Pco each have four
units. The third column is plain. The fourth has one Zstd frame.
Counts below are opens / column decodes / compressed units / regions.
Unit counts are inferred from forced slices and the pinned decompression
loops. Vortex itself was unmodified.

|Projection|Default|Default trial|Inline|
|---|---:|---:|---:|
|Three, busy|3/3/8/1|3/3/8/1|3/3/8/1|
|Three, idle|3/3/8/1|3/12/8/4|3/12/8/4|
|Four, idle|4/4/9/1|4/4/9/1|4/4/9/1|

## Full default files

Three alternating rounds per quiet.sh comparison, median, node 1 with
16 hardware threads. All sides Ohm 1.100.0-18 release, Ohm defaults off,
16 codegen units, LTO off, join-counts and remote. Timed scans compared
row counts. Lineitem returned 6001215 rows and hits_0 returned 1000000.
Columns compare merge / post-open trial / retained code, before the
contiguous-tail cap correction. CPU and wall are milliseconds.

|Scan|Workers|CPU|Wall|Decodes|Regions|
|---|---:|---:|---:|---:|---:|
|Lineitem|8|210/219/196|54/60/52|368/192/192|23/12/12|
|Lineitem|32|199/213/184|45/58/51|736/192/192|46/12/12|
|Hits|8|228/192/179|56/151/138|916/181/181|8/1/1|
|Hits|32|300/187/160|55/144/117|3226/181/181|30/1/1|

Dropped the trial. It added no regions. Hits regressed because the merge
split unopened encodings freely and unknown cuts keep the pack together.

Checks passed with Ohm. Planner 582, reviews 6 + 2 and 2000 mixed seeds
each with and without pages, core 148, Vortex differential 16 plus both
exact file diagnostics, seam, cuts in both layouts and host 6. Generated
execution ran 2000 seeds and 6250 variants. Existing ignores stayed set.
