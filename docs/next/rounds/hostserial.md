# Scalar aggregate parallelism

The lattice keeps the suffix of the file on the current worker. At Concat,
even an unanswered scalar SUM has a reduction candidate, so it misses
the adjacent group cut. Learning filter zones also disables that cut
because aggregates retain the tables. Both divide and the pre-emit cut
exclude scalars. The remaining cut is after the partial is made. Until
then there is no next group for another worker to take, even on a read wait.
