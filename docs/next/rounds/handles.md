# Typed inputs

Baseline 5227ad93. Counting allocations in an isolated test binary over 10,000
shared-codec pages with one span and a dictionary. Construction includes the
Arc of the plan. Opening keeps both inputs in an Arc. No scan or I/O in this count.

Prototype direction: bind requests to handles inside the callback. A handle has
no public constructor and takes no second set of inputs. Keep the codec allocation
shared across the run and borrow typed pieces during decode.
