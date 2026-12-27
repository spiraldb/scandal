# Scaling the cursor from bed6b2a8b

Two sockets × eight cores × two threads. 32 uses all hardware threads. 64 and 128 oversubscribe.
One byte slot lands with every seat asleep. The one seat it calls takes the continuation
and publishes one successor. The last driver then broadcasts, before scan completion.

| Seats | Landing callbacks | Successor callbacks |
|---:|---:|---:|
|1|1|0|
|8|1|7|
|32|1|31|
|64|1|63|
|128|1|127|

Ohm core test `one_landing_followed_by_one_successor`. This isolates callbacks, not the cost of waking real threads.
SQL, replay and concurrency measurements pending.

## First measurement

Ohm release, six cases, one OS thread per cursor seat and full DataFusion SQL separately.
V-T6, V-T18 (grouped lineitem replay), V-sparse on SF10, P-T1 on SF30, V-C20 on 100 files,
P-top on 20. At 64, across 49,722 replay takes, 47,219 were taken away from their maker.
Thread CPU acquiring / holding as a share of replay CPU was 0.04/0.05% history,
0.50/0.27% wants and 0.03/0.02% landing sums, including clock overhead.
V-sparse alone spent 2.06% acquiring wants. DataFusion checked locality over 1,662,008 entries.
Logs and temporary probes in `/mnt/nvme/sn/bench/scale` (base and instr).

The cursor now rings once for a run and once when a take gives back a suffix.
One successor rings one peer at 128. DataFusion needs a shared bell because a partition
can be kept unpolled even after Pending (lifetime.rs). One registration covers them all.
The suffix race and shared registration passed Loom. Locality is fixed when the scan opens.
