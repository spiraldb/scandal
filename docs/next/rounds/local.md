# Local ownership on e650e7e4

The joined gate was expected to retire failed reads before a later bind.
With f92b2e3a, 872317984 failed 8/200 parallel replays at 32 workers.
A live handle can outlast demand, so removal at last drop is too late.
872392007 passed, including its original width. Both seeds passed 200 scan
replays each at 32 and 872392007 passed 200 parallel replays there.

The sealed two-flight witness first woke neither waiter. The one-slot
test also failed when required to withdraw and pass capacity to a peer.
