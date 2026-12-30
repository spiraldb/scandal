-- S0
SELECT COUNT(*) FROM statpopgen;

-- S1
SELECT array_length("GT") FROM statpopgen LIMIT 1;

-- S2
SELECT "GT" FROM statpopgen;

-- S3
SELECT "CHROM", "POS", "REF", "ALT",
       1.0 - CAST(LIST_SUM("GT") AS DOUBLE)
           / (2 * LIST_SUM(LIST_TRANSFORM("GT", lambda g: g IS NOT NULL))) AS reference_allele_frequency
FROM statpopgen;

-- S4
SELECT "CHROM", "POS", "REF", "ALT",
       CAST(LIST_SUM("GT") AS DOUBLE)
           / (2 * LIST_SUM(LIST_TRANSFORM("GT", lambda g: g IS NOT NULL))) AS alternate_allele_frequency
FROM statpopgen;

-- S5
SELECT "CHROM", "POS", "REF", "ALT",
       LIST_SUM(LIST_TRANSFORM("GT", lambda g: g IS NOT NULL)) AS n_called
FROM statpopgen;

-- S6
SELECT "CHROM", "POS", "REF", "ALT",
       LIST_SUM(LIST_TRANSFORM("GT", lambda g: g == 0)) AS N_HOM_REF,
       LIST_SUM(LIST_TRANSFORM("GT", lambda g: g == 1)) AS N_HET,
       LIST_SUM(LIST_TRANSFORM("GT", lambda g: g == 2)) AS N_HOM_ALT
FROM statpopgen;

-- S7
SELECT *
FROM statpopgen
WHERE "CHROM" == 'chr21' AND "POS" == 5030278;

-- S8
SELECT *
FROM statpopgen
WHERE "CHROM" == 'chr21' AND "POS" >= 5030300 AND "POS" <= 5031000;

-- S9
SELECT "CHROM", "POS", SUM(LIST_SUM("GT")) AS N_ALTS
FROM statpopgen
GROUP BY "CHROM", "POS";

-- S10
SELECT *
FROM (
    SELECT "CHROM", "POS", "REF", "ALT", "GT",
           1.0 - CAST(LIST_SUM("GT") AS DOUBLE)
               / (2 * LIST_SUM(LIST_TRANSFORM("GT", lambda g: g IS NOT NULL))) AS reference_allele_frequency
    FROM statpopgen
)
WHERE reference_allele_frequency > 0.9 OR reference_allele_frequency < 0.1;

-- U1
SELECT "POS", "QUAL", UNNEST("GT") AS gt FROM statpopgen;

-- U2
SELECT "POS", COUNT(*) AS n, SUM(gt) AS dosage
FROM (SELECT "POS", UNNEST("GT") AS gt FROM statpopgen) AS calls
GROUP BY "POS";

-- U3
SELECT "POS", "QUAL", UNNEST("GT") AS gt FROM statpopgen
WHERE "CHROM" = 'chr21' AND "POS" BETWEEN 5030300 AND 5031000;

-- U4
SELECT * FROM (SELECT "POS", "QUAL", UNNEST("GT") AS gt FROM statpopgen) AS calls
WHERE gt = 2;

-- U5
SELECT "POS", UNNEST("GT") AS gt, UNNEST("DP") AS dp FROM statpopgen;

-- U6
SELECT "value", address, frame.line AS line_number
FROM (
    SELECT "value", loc.address AS address, UNNEST(loc.lines) AS frame
    FROM (SELECT "value", UNNEST(locations) AS loc FROM stacktraces) AS locations_by_sample
) AS lines_by_location;
