# Cursor on the DataFusion device

Merged ngates/sn-duel at bf78e6ec. The build uses Ohm with defaults off,
six jobs, release with LTO off and 16 codegen units. All arms share the
executable. Cursor registers its blocked work on byte slots from a take.
An issued Read carries the exact slots back, so delivery needs no scan
directory lock. Device submission uses the process bank. For now the
flight window is local to one scan. Concurrent scans can oversubscribe it.
