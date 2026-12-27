# Cursor ownership at 325ecfb03

The review in archrev.md describes the earlier e4c96b3bd. This branch includes the incoming C23 and reader fixes.

1. A span is bound before flattening. Named byte keys include revision and range. SQL hosts resolve the handle against the binding. Sibling directories keep their own listings. Removed reverse pointer routing and the separate cache of parsed values. Bytes, recipes (including whole arrays) and selected pages use typed slots. Selection stays page-local. The unused hold and list-offset probes both failed before and passed after.
