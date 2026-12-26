# One worker on the DataFusion host

The prediction was that a single poller repeatedly scans parked work.
Callgrind on the supplied compare, SCANDAL_PAIRS=count, one partition,
serial2 QG on SF1, collecting Owner::step, puts 3,692 of 4,221 M Ir in
Lattice::advance. Rows::selected_in costs 2,917 M inclusive. When two
stretches survive, Rows::select expands even dense bitmaps to individual
runs and rebuilds them. visit_runs takes 1,844 M and from_ranges 1,068 M.
The device and the queue are outside this cost. Checking why the planner
combines these selections and how the work grows with file size.
