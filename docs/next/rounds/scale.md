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
