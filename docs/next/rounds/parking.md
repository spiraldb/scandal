# Waiting for a wake

Run the scandal-next library test `generated_parking` with the fuzz profile.
`SCANDAL_SEED` is the first case and `SCANDAL_CASE_COUNT` the length.
A single host thread consumes each worker bit before entering step. Only
a ring can restore that bit after Idle. Pulling is a separate action with a
shared reader bell and a limited number of outstanding tokens. A successful
pull keeps the invitation until None. Completion alone gives back capacity.
The trace records the last fifty actions, live seats, runnable bits (65536
for readers) and bytes charged to the shared bank.

`generated_cases_on_workers` tests answers. It chooses even idle workers and
drains reads after every step. The cursor fixture completes reads in the same
turn. Neither requires the notification an asynchronous host sleeps on.
