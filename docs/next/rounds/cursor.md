# Cursor trial on joined6

Separate execution path. The control remains the oracle. The first models exercise
prefix ownership, last finish, terminal publication, sleep and late coverage.

Stage 1 passed sleeping callers (1/2/8/32, one departing), panic and four
Loom models at two preemptions (89/29/63/4 schedules for takers, sleep,
cancel and late ends). Model the Crossbeam FIFO contract with Loom's mutex.

The unbounded Loom run passed too (98,376/1,024/490/4 schedules).
Stage 2 passed twice. At 1/2/8/32 seats, 16,384 zones of 64 rows give
8,589,410,304 on both the joined scan and cursor, zero payload, at most
one partial per active seat. The control is driven in random seat order.
