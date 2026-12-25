# Output

Before the fixes I reproduced every local finding.
1. An explicit zero-row emit vanished. Advice changed mask 240 to 16 with count 4.
   LIMIT 1 attached count 4 to one row.
2. Claim rebuilt the owner (pointer mismatch).
3. Root drop ended with wake mask 0 instead of 8.
4. The next task popped with the finished head still invisible.
5. Width 2 opened 12 positions. A second worker got none of two spare jobs.
   After another worker emptied the queue, pop returned zero of two spare.
6. Ready shared a line with head. Host took a section per item. A gap close
   wrote five fields for one change. Three positions needed drop checks.
7. The shared-debt model missed head 4 when the first asker was 8.
8. Empty next followed by end still left a batch.
Further failing tests caught a late cancel dropping its error under lock,
host take bypassing publication, and three sections for two claims under advice.

Serial and Ask::Close preserve Some even at zero. Advice can withdraw a
region, never edit a made pair. As in shipped Emit, aggregates bypass
row limits. Unnest limits belong above expansion. A projection limit must
supply the prefix operation, run on host take outside the section.
Scope should expose &Rows on a region token (a newtype wrapping Token
with R = Rows). Detaching and reattaching is unnecessary.
The queue moves that token intact. Its weak owner avoids cycles.
A single unopened suffix can wait past the edge. Reoffer deferred cuts.
Claim leaves half for others. Start a whole packet or pop one and return excess
when the queue empties. Exchange takes already made finishes by value.
Only pure claims can return busy. No private packet can hold a finish.
Shared::change publishes differences and selects sleepers, including on drop.
Work or a head change wakes a worker, delivery the host, end all. Drain detaches all
ready runs. Poll::Pending and Ready(None) distinguish empty from drained.
Scope still needs live subscriber membership on refusal and a retry on
late subscription. Output wakes on head movement. No integrated scan run.

Ohm counts first, 32 workers. Plain / cut allocations, finish then exchange.
    µs/items  packets   sections       allocations
    140/7        717    717 / 749      735 / 754    767 / 792
      6/166      585    585 / 617      602 / 762    634 / 789
One section a packet plus initial claims. Shrinking input entries cost
10,012 allocations for 5,000 singles. Keeping weak references until host
take lets the packet move intact. Only held packets need storage off the ring.

Final quiet.sh ALL=1, Ohm release, no LTO, 16 codegen units. Three rotating
rounds, median private / summed thread CPU (%), host drain after timing.
    µs/items    finish plain / cut    exchange plain / cut
    140/1           96.59 / 96.32          97.50 / 97.93
    140/7           99.62 / 99.63          99.67 / 99.58
      6/166         97.49 / 98.27          98.01 / 97.64
98% misses for singles, plain 6 finish and cut 6 exchange. Core counts tests
passed including 20,000 schedules, plus 13 Loom models (nine output).
