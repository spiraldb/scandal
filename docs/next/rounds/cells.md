# Shared cell lifetimes, deferred

In a 1,000-file probe alternating two 48 KiB values, a directory holding
both cells decoded them twice in total. Scan charged neither retained value.
Without the directory hold both scan and gather decoded 1,000 times,
even at 1 MiB. Gather can charge held values but cannot shed them on pressure.
Soft limits stand. Position deletes use the directory lifetime.

A possible later design keeps Scope's key and recipe, with a weak reference
to a generation. A generation owns a Slot and one charge at the format's
reported weight. The first user makes it, concurrent users share it, and
one owner pin keeps it idle until pressure. A host cache can own that pin
instead. Release idle pins before parking, respecting known future use,
then remake cost per byte. The last user refunds. A dead weak reference
starts a fresh generation through the ordinary read and decode path.

Synchronize publication per key. Detach pins under the owner lock and drop
outside all locks so refunds can wake callers. This could replace permanent
directory pins, gather page retention and special footer credit transfers.
Clones escaping a slot, foreign buffers and growing aggregates need separate
accounting. Scatter map sharing and reservation transfers remain deferred.
