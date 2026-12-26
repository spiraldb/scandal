# Joined3

9f51acf9 brings e22ce0a6 into 4af3840f. Keep both latency cases in pricing.
83d70334 adds local pins and handles. The judge takes a read once and
keeps its ledger lock through delivery when workers race a landing.
The planner retains the sibling notification across Enter and Slots
(9409f4c3). Issue counts all physical bytes, including padding. Landing
follows only the linked wanted pieces. Old handles retain their error
while the directory immediately admits a new request.

Checks and measurements in progress.
