# Scattered reads

One host worker, warm catalog, 32 files of 16,384 rows. Each row has an
ordered i64, its permutation modulo 2³² and 64 bytes of text. All three
fields are projected. Positions preserve request order. Training permutes
all 524,288 rows without replacement, eight 1,024-row batches ahead.
Gather counts completed column blocks at scatter, once across subscribers.
