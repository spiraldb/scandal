# Parquet reads at eight workers

On sn-advice the three largest increases in physical reads were T9 (+433),
T21 (+421) and T15 (+411) on DataFusion, T12 (+456), T19 (+377) and
T8 (+330) on DuckDB. Compare the first engine with the new core.
The SF1 lineitem footer describes 49 groups and 784 column chunks.
736 have six data pages each and 48 have seven. In group zero the first
three chunks occupy [4,964882), with data starting at 32462, 477341 and
749392. The indexes start at 177401638, the offset indexes at 177500939.
