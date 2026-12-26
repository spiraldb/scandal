# Cutting an opened leaf

## hits_0.vortex

I opened each segment in the default file and asked the leaf before and
after opening. All 339 row-bearing segments say `Unknown` then `Anywhere`.
There are zero `Whole` and zero `At`. The table lists each distinct root
encoding by column, with segment counts. D marks a layout dictionary,
where the row-bearing segment stores codes. The table of values has its own
domain. Names without a prefix are in the vortex namespace.

The pinned f76caba slice implementations take views for primitive and
constant data. Bitpacking adjusts the packed offset and slices patches.
FoR slices encoded values and the corresponding references. RunEnd searches
the ends and slices the resulting run range. Sparse slices patches.
Dict slices codes and keeps the values. FSST holds its symbols, slices
VarBin offsets through the extra end and slices the lengths. DateTimeParts
slices all three children. No correction to these 339 answers is needed.

|Field|Name|Opened|Encoding|
|---:|---|---|---|
|0|WatchID|Anywhere|fastlanes.for.v2 ×8|
|1|JavaEnable|Anywhere|runend ×2|
|2|Title|Anywhere|D fastlanes.bitpacked.v2 ×11, D primitive ×1|
|3|GoodEvent|Anywhere|constant ×1|
|4|EventTime|Anywhere|datetimeparts ×8|
|5|EventDate|Anywhere|constant ×1|
|6|CounterID|Anywhere|D runend ×1, runend ×1|
|7|ClientIP|Anywhere|runend ×4|
|8|RegionID|Anywhere|D runend ×1, runend ×1|
|9|UserID|Anywhere|D runend ×2, runend ×1|
|10|CounterClass|Anywhere|constant ×1|
|11|OS|Anywhere|runend ×2|
|12|UserAgent|Anywhere|runend ×2|
|13|URL|Anywhere|D primitive ×4, D fastlanes.bitpacked.v2 ×17|
|14|Referer|Anywhere|D fastlanes.bitpacked.v2 ×17|
|15|IsRefresh|Anywhere|fastlanes.bitpacked.v2 ×1, sparse ×1|
|16|RefererCategoryID|Anywhere|runend ×1, dict ×1|
|17|RefererRegionID|Anywhere|D fastlanes.bitpacked.v2 ×1, fastlanes.bitpacked.v2 ×1|
|18|URLCategoryID|Anywhere|runend ×2|
|19|URLRegionID|Anywhere|dict ×1, runend ×3|
|20|ResolutionWidth|Anywhere|D runend ×1, runend ×1|
|21|ResolutionHeight|Anywhere|D runend ×1, runend ×1|
|22|ResolutionDepth|Anywhere|runend ×2|
|23|FlashMajor|Anywhere|D runend ×1, runend ×1|
|24|FlashMinor|Anywhere|runend ×2|
|25|FlashMinor2|Anywhere|D runend ×1, runend ×1|
|26|NetMajor|Anywhere|D runend ×1, runend ×1|
|27|NetMinor|Anywhere|D runend ×1, runend ×1|
|28|UserAgentMajor|Anywhere|runend ×2|
|29|UserAgentMinor|Anywhere|D runend ×1, runend ×1|
|30|CookieEnable|Anywhere|D fastlanes.bitpacked.v2 ×1, runend ×1|
|31|JavascriptEnable|Anywhere|runend ×2|
|32|IsMobile|Anywhere|D runend ×1, runend ×1|
|33|MobilePhone|Anywhere|D runend ×1, runend ×1|
|34|MobilePhoneModel|Anywhere|D runend ×1, runend ×1|
|35|Params|Anywhere|constant ×1|
|36|IPNetworkID|Anywhere|runend ×3, dict ×1|
|37|TraficSourceID|Anywhere|fastlanes.for.v2 ×2|
|38|SearchEngineID|Anywhere|runend ×1, fastlanes.bitpacked.v2 ×1|
|39|SearchPhrase|Anywhere|D runend ×1, fastlanes.bitpacked.v2 ×1|
|40|AdvEngineID|Anywhere|runend ×1, fastlanes.bitpacked.v2 ×1|
|41|IsArtifical|Anywhere|fastlanes.bitpacked.v2 ×2|
|42|WindowClientWidth|Anywhere|runend ×2|
|43|WindowClientHeight|Anywhere|runend ×2|
|44|ClientTimeZone|Anywhere|D runend ×1, runend ×1|
|45|ClientEventTime|Anywhere|datetimeparts ×8|
|46|SilverlightVersion1|Anywhere|runend ×2|
|47|SilverlightVersion2|Anywhere|D runend ×1, runend ×1|
|48|SilverlightVersion3|Anywhere|D runend ×1, runend ×1|
|49|SilverlightVersion4|Anywhere|dict ×2|
|50|PageCharset|Anywhere|D runend ×1, sparse ×1|
|51|CodeVersion|Anywhere|D runend ×1, sparse ×1|
|52|IsLink|Anywhere|fastlanes.bitpacked.v2 ×2|
|53|IsDownload|Anywhere|constant ×1, fastlanes.bitpacked.v2 ×1|
|54|IsNotBounce|Anywhere|fastlanes.bitpacked.v2 ×2|
|55|FUniqID|Anywhere|D runend ×2, runend ×1|
|56|OriginalURL|Anywhere|D runend ×1, D fastlanes.bitpacked.v2 ×10|
|57|HID|Anywhere|D primitive ×11|
|58|IsOldCounter|Anywhere|constant ×1|
|59|IsEvent|Anywhere|constant ×1|
|60|IsParameter|Anywhere|constant ×1|
|61|DontCountHits|Anywhere|fastlanes.bitpacked.v2 ×2|
|62|WithHash|Anywhere|constant ×1|
|63|HitColor|Anywhere|D fastlanes.bitpacked.v2 ×1, fastlanes.bitpacked.v2 ×1|
|64|LocalEventTime|Anywhere|datetimeparts ×8|
|65|Age|Anywhere|D runend ×1, runend ×1|
|66|Sex|Anywhere|runend ×2|
|67|Income|Anywhere|runend ×2|
|68|Interests|Anywhere|runend ×2|
|69|Robotness|Anywhere|runend ×2|
|70|RemoteIP|Anywhere|runend ×4|
|71|WindowName|Anywhere|runend ×3, fastlanes.for.v2 ×1|
|72|OpenerName|Anywhere|constant ×1|
|73|HistoryLength|Anywhere|fastlanes.for.v2 ×1, runend ×1|
|74|BrowserLanguage|Anywhere|D runend ×1, runend ×1|
|75|BrowserCountry|Anywhere|D runend ×1, runend ×1|
|76|SocialNetwork|Anywhere|constant ×1|
|77|SocialAction|Anywhere|constant ×1|
|78|HTTPError|Anywhere|constant ×1|
|79|SendTiming|Anywhere|constant ×1, fastlanes.bitpacked.v2 ×2, runend ×1|
|80|DNSTiming|Anywhere|fastlanes.bitpacked.v2 ×4|
|81|ConnectTiming|Anywhere|fastlanes.bitpacked.v2 ×4|
|82|ResponseStartTiming|Anywhere|fastlanes.bitpacked.v2 ×4|
|83|ResponseEndTiming|Anywhere|fastlanes.bitpacked.v2 ×4|
|84|FetchTiming|Anywhere|fastlanes.bitpacked.v2 ×4|
|85|SocialSourceNetworkID|Anywhere|D runend ×1, sparse ×1|
|86|SocialSourcePage|Anywhere|D runend ×1, sparse ×1|
|87|ParamPrice|Anywhere|constant ×1|
|88|ParamOrderID|Anywhere|constant ×1|
|89|ParamCurrency|Anywhere|constant ×1|
|90|ParamCurrencyID|Anywhere|constant ×1|
|91|OpenstatServiceName|Anywhere|D fastlanes.bitpacked.v2 ×1, runend ×1|
|92|OpenstatCampaignID|Anywhere|D runend ×1, runend ×1|
|93|OpenstatAdID|Anywhere|dict ×16|
|94|OpenstatSourceID|Anywhere|D runend ×1, sparse ×1|
|95|UTMSource|Anywhere|D fastlanes.bitpacked.v2 ×1, runend ×1|
|96|UTMMedium|Anywhere|D fastlanes.bitpacked.v2 ×1, runend ×1|
|97|UTMCampaign|Anywhere|D fastlanes.bitpacked.v2 ×1, runend ×1|
|98|UTMContent|Anywhere|D fastlanes.bitpacked.v2 ×1, runend ×1|
|99|UTMTerm|Anywhere|D fastlanes.bitpacked.v2 ×1, sparse ×1|
|100|FromTag|Anywhere|constant ×7, dict ×8, fsst ×1|
|101|HasGCLID|Anywhere|fastlanes.bitpacked.v2 ×1, constant ×1|
|102|RefererHash|Anywhere|D primitive ×4|
|103|URLHash|Anywhere|D primitive ×5|
|104|CLID|Anywhere|constant ×1, sparse ×1, runend ×1, fastlanes.bitpacked.v2 ×1|

## Why the previous trial made no regions

A serial replay delivered the 339 opens and 119 dictionary prerequisites
together and split eight ways. With the real host, all six replays of
the original trial at 8 and 32 workers came back to division with a
decode already started. An early dictionary completion was counted as
new row coverage. That released its siblings while the other opens were
still pending. The direct test of this ordering failed before the fix.
Only coverage changes should release a newly eligible decode. A busy
worker still declares the opens and decodes in one turn.

## Which cuts pay

A physical end still goes first. If the cheapest candidate crosses
unopened leaves in a covered direct projection, and idle workers could
pay for division, the planner asks for all required inputs together.
It uses the ordinary open subscriptions, then prices the cut again.
The engine used to forecast an entire parent's output as soon as it
parked for those opens. That left room for only two workers in much
of the hits tail. It now seeds that forecast on a pending emit.

A whole page contributes no parallel work on the rows that overlap it.
The extra work costs the smaller of a repeated page and two batch
views at the same per-field rate as other crossings. For a large whole
page, both regions request one full selection under the shared decode
key. The recipe materializes it once and the narrow recipes take their
slices. A resident page already has that path. A small nonresident page
can repeat. This estimate uses rows, without per-codec calibration.
The existing worker memory target can still force a cut when it
reduces the working set. If every projected page would have to stay
whole, division cannot help that target.

The compression test forces all 524288 i64s through four Zstd frames,
four Pco pages and a primitive column. With idle workers both layouts
produce four regions. Adding one single-frame Zstd column gives two
regions, nine compressed units and one shared primitive backing. A busy
worker uses one turn. The test also checks two dictionary cases outside
hits. Dictionary values can stay encoded when the codes
slice. Framed u32 codes over i64 values need the codes' width.

## Streaming

The first unpaid run used to compete with the **observed** round trip
in bytes. Joining four-byte gaps changed completion samples and hence
that threshold. Ready work could even hide the entire latency. The scan
then bound the remaining suffix as one decode, waiting on its last page.
The streaming decision now compares unpaid bytes with the host's initial
flight, floored at the existing minimum transfer batch. Actual admission
and scheduling still use live samples. Using just the minimum on a long
link fragmented the simulated reads, which is why the host flight matters.

## Completion order

Fixed-input dictionary leaves now keep that property when they become
an entries cell. Their bytes are requested with the codes, but a late
values table cannot hold up the cut. The ordering test supplies either
the values alone or all the row-bearing opens alone. Only the second
case may divide.

Parquet differential seed 6 exposed another ordering problem. The
required description replaced a field while its optional refinement
remained eligible. Reapplying it to the old field failed with
`missing column`. Installing the description now retires the old offer.

## Performance against 43a4e82a

**Ten of 60 comparisons exceeded the 5% limit.** On local hits full, 8 and 32 workers make
8 and 30 regions again. The same 916 and 3226 column decodes as the
baseline now take 294 and 295 requests, down from 418 and 425. But
the baseline could overlap its first decodes with later reads by
assuming all encodings were sliceable. The default file still waits
for the row-bearing opens before giving away work. The delay remains
visible even with only seven columns.

I dropped three experiments. Subdividing with outstanding subscriptions
copied the waits to both sides and raised CPU. Writing reads directly
into spare capacity saved little with two readers. Waiting on just
the midpoint crossings gave 70/66 ms at 8/32 against 68/68 for the
retained approach in that session, and failed to release a cut with
an aligned resident sibling.

Local Vortex lineitem seven at one worker released 12 runs, up from
eight on the baseline, and saved 106 requests for 424 extra bytes.
The simulated version saved nine requests. Some workloads still use
more requests. In particular, simulated Vortex lineitem full at 32
workers had 142 versus 89. Individual times were 834, 821, 452 ms
against 445, 365, 528. The simulated store delays 1% of GETs based
on their start offsets. Changing the grouping changes which GETs are
delayed. All slow runs are included.

### Method

Three alternating pairs per case under quiet.sh on node 1, limited to
115 seconds per session. Both sides used Ohm 1.100.0-18 with defaults
off, release, LTO off, 16 codegen units, join-counts and remote. The
baseline is the 43a4e82a binary from the first slice round. The timed
driver only ran the joined engine. A temporary example harness selected
the same projections for the two builds and was removed after use.

H and HP are hits_0 Vortex and Parquet. V and P are SF1 lineitem Vortex
and Parquet. R prefixes the simulated 64-slot store with a 30 ms,
2 GB/s prior, using the same hits files and SF10 lineitem parts 00–02.
Seven means fields 4–10. Q1 is the lineitem shipdate filter through
day 10471 with fields 4–9. Hits has no shipdate. Timings checked row
counts in every run. Differential tests check values separately.
Each cell gives baseline / branch medians. Change is wall time.
The simulated driver does not report regions.
The branch column is e65236f6 with Parquet Q1 remeasured on 936e869e
after the refinement fix. Only the filtered Parquet plans in this
matrix offer that refinement. Bold changes exceed 5%.

|Scan|Workers|Rows|Reads|Bytes|CPU ms|Wall ms|Change|Regions|
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|H full|1|1000000|293/293|90775888/90775884|186.84/181.72|143.15/140.14|-2.1%|1/1|
|H full|8|1000000|418/294|90775328/90775884|190.08/185.57|53.84/69.01|**+28.2%**|8/8|
|H full|32|1000000|425/295|90776152/90775884|312.93/307.4|54.65/68.8|**+25.9%**|30/30|
|RH full|1|1000000|75/75|90842280/90842280|126.75/124.81|314.47/316.47|+0.6%|–|
|RH full|8|1000000|79/72|90842264/90842292|127.55/127.12|319.02/467.93|**+46.7%**|–|
|RH full|32|1000000|80/72|90842260/90842296|135.57/123.57|320.14/314.66|-1.7%|–|
|H seven|1|1000000|24/14|4000524/4000564|13.06/11.98|11.14/9.96|-10.6%|1/1|
|H seven|8|1000000|24/14|4000524/4000564|16.12/13.28|3.63/4.21|**+15.9%**|8/8|
|H seven|32|1000000|24/21|4000524/4000536|16.84/13.49|3.65/4.97|**+36.1%**|8/8|
|RH seven|1|1000000|25/4|4066060/4066144|12.85/11.62|239.23/85.26|-64.4%|–|
|RH seven|8|1000000|25/18|4066060/4066088|13.28/12.87|239.14/239.18|+0.0%|–|
|RH seven|32|1000000|25/22|4066060/4066072|14.49/14.16|239.42/239.33|-0.0%|–|
|HP full|1|1000000|9/9|118012498/118012498|603.53/632.67|504.65/532.15|**+5.5%**|9/9|
|HP full|8|1000000|9/9|118012498/118012498|755.02/776.97|146.97/154.21|+4.9%|9/9|
|HP full|32|1000000|9/9|118012498/118012498|657.21/701.62|138.4/138.57|+0.1%|9/9|
|RHP full|1|1000000|11/11|118094282/118094282|523.69/536.63|2032.73/734.59|-63.9%|–|
|RHP full|8|1000000|11/11|118094282/118094282|528.34/744.88|2036.93/377.61|-81.5%|–|
|RHP full|32|1000000|11/11|118094282/118094282|535.0/719.68|2042.71/372.83|-81.7%|–|
|HP seven|1|1000000|9/9|8308130/8308130|33.52/34.22|26.29/27.13|+3.2%|9/9|
|HP seven|8|1000000|9/9|8308130/8308130|35.9/37.37|8.4/8.17|-2.6%|9/9|
|HP seven|32|1000000|9/9|8308130/8308130|35.67/37.13|8.48/8.72|+2.8%|9/9|
|RHP seven|1|1000000|11/11|8389914/8389914|35.73/32.38|449.32/130.22|-71.0%|–|
|RHP seven|8|1000000|11/11|8389914/8389914|36.4/49.12|449.36/110.83|-75.3%|–|
|RHP seven|32|1000000|11/11|8389914/8389914|38.64/52.87|450.64/111.71|-75.2%|–|
|V full|1|6001215|588/234|155493292/155494708|221.57/158.34|149.79/101.57|-32.2%|3/12|
|V full|8|6001215|579/553|155493328/155493432|188.59/181.24|49.0/47.93|-2.2%|22/25|
|V full|32|6001215|590/566|155493284/155493380|193.93/187.86|42.66/40.87|-4.2%|46/46|
|RV full|1|11248749|79/73|299624500/299624524|171.89/167.95|1738.77/1598.08|-8.1%|–|
|RV full|8|11248749|164/95|299624160/299624436|178.45/182.75|1163.13/564.25|-51.5%|–|
|RV full|32|11248749|89/142|299624460/299624248|198.75/201.88|444.96/821.04|**+84.5%**|–|
|V seven|1|6001215|200/94|39801532/39801956|75.2/65.38|56.75/43.81|-22.8%|8/12|
|V seven|8|6001215|200/137|39801532/39801784|88.63/87.06|26.26/20.16|-23.2%|20/20|
|V seven|32|6001215|196/195|39801548/39801552|105.47/81.87|20.81/17.02|-18.2%|41/27|
|RV seven|1|11248749|46/37|74805524/74805564|107.89/100.12|527.15/420.29|-20.3%|–|
|RV seven|8|11248749|59/63|74805472/74805456|101.7/110.46|519.58/270.64|-47.9%|–|
|RV seven|32|11248749|71/66|74805424/74805444|105.8/111.64|328.14/276.49|-15.7%|–|
|V q1|1|5916591|200/155|39801532/39801712|101.3/106.19|89.5/93.46|+4.4%|1/1|
|V q1|8|5916591|200/131|39801532/39801808|94.92/92.55|20.97/22.45|**+7.0%**|12/12|
|V q1|32|5916591|200/198|39801532/39801536|99.66/98.59|21.28/21.64|+1.7%|12/12|
|RV q1|1|11090175|181/78|74804996/74805408|109.67/106.03|723.96/468.8|-35.2%|–|
|RV q1|8|11090175|163/87|74805068/74805372|122.17/123.37|469.08/313.11|-33.2%|–|
|RV q1|32|11090175|93/100|74805348/74805320|113.11/118.3|412.91/335.39|-18.8%|–|
|P full|1|6001215|49/49|177401634/177401634|1011.45/989.45|919.07/896.47|-2.5%|49/49|
|P full|8|6001215|49/49|177401634/177401634|1407.6/1310.22|174.82/166.67|-4.7%|49/49|
|P full|32|6001215|49/49|177401634/177401634|1656.04/1647.93|131.09/132.42|+1.0%|49/49|
|RP full|1|11248749|96/96|307406433/307406433|2144.69/2095.79|8021.03/2418.17|-69.9%|–|
|RP full|8|11248749|96/84|307406433/307406433|2182.1/2761.63|8025.0/495.92|-93.8%|–|
|RP full|32|11248749|96/90|307406433/307406433|2192.51/3871.32|7906.72/438.17|-94.5%|–|
|P seven|1|6001215|49/49|52232705/52232705|263.33/255.39|237.75/230.47|-3.1%|49/49|
|P seven|8|6001215|49/49|52232705/52232705|369.42/378.46|45.24/47.39|+4.8%|51/52|
|P seven|32|6001215|49/49|52232705/52232705|511.79/526.02|43.45/43.74|+0.7%|146/143|
|RP seven|1|11248749|96/96|78276386/78276386|567.21/491.37|4204.61/737.87|-82.5%|–|
|RP seven|8|11248749|96/96|78276386/78276386|657.0/851.95|4260.05/253.89|-94.0%|–|
|RP seven|32|11248749|96/96|78276386/78276386|595.64/1062.36|4124.54/254.05|-93.8%|–|
|P q1|1|5916591|60/60|52233545/52233545|372.13/346.33|350.53/323.6|-7.7%|49/49|
|P q1|8|5916591|161/129|52240504/52239118|493.47/526.91|70.9/68.31|-3.7%|49/49|
|P q1|32|5916591|106/148|52237241/52240840|669.24/676.4|60.4/63.65|**+5.4%**|49/49|
|RP q1|1|11090175|106/106|78278421/78278421|692.74/648.05|984.02/933.44|-5.1%|–|
|RP q1|8|11090175|192/182|78284119/78283305|1073.01/1051.52|352.48/379.48|**+7.7%**|–|
|RP q1|32|11090175|158/154|78276386/78276386|1322.15/1338.64|344.25/257.08|-25.3%|–|

## Verification

All checks below passed under Ohm. No formatting or Clippy runs.

|Check|Result|
|---|---|
|Planner library with counters|582 passed, one existing ignore|
|lattice_review and ownreview|6 and 2 passed|
|Mixed differential review|2000 seeds each with and without pages|
|Core with counts|31 library tests, 149 including integration suites, two timing tests ignored|
|Vortex differential|16 passed, exact_reads ignored|
|Parquet differential|20 passed, exact_reads ignored|
|Vortex compressed pages|Passed in default and inline layouts|
|Generated execution|2000 seeds, 6250 variants, zero skipped|

The exact_reads diagnostics require a separate file, field and midpoint.
I left them disabled. The mixed review used 2000 seeds per mode in
place of the longer ignored campaign.
