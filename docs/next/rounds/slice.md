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

The compression test forces all 524288 i64s through four Zstd frames,
four Pco pages and a primitive column. With idle workers both layouts
produce four regions. Adding one single-frame Zstd column gives two
regions, nine compressed units and one shared primitive backing. A busy
worker uses one turn. The same test caught two overly cautious dictionary
answers beyond hits. Dictionary values can stay encoded when the codes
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
