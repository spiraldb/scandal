# DuckDB async reads

V-T6, cursor, eight workers. The saved joined9 trial hung locally. In one stack sample five pipeline workers and three readers were scheduling more readers, and 16 threads were in DuckDB's FinishTask. A single old more_reads count can keep the scheduling loop running forever when tasks finish faster than it submits them.

The saved joined9 production binary also hung over DuckDB httpfs on localhost. For 0, 1 and 30 ms added per GET, 1/3, 0/3 and 0/3 timed out. Completed answers agreed. The local trial uses SCANDAL_TEST_LOCAL_ASYNC in the DuckDB test harness only.
