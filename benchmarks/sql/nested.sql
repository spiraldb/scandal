-- N1
SELECT SUM(array_length(lines)) AS line_count
FROM order_lines;

-- N2
SELECT SUM(item.quantity) AS units
FROM (SELECT UNNEST(lines) AS item FROM order_lines) AS items;

-- N3
SELECT item.shipmode AS shipmode,
       SUM(CASE WHEN o_orderpriority IN ('1-URGENT', '2-HIGH') THEN 1 ELSE 0 END) AS high_count,
       SUM(CASE WHEN o_orderpriority IN ('1-URGENT', '2-HIGH') THEN 0 ELSE 1 END) AS low_count
FROM (SELECT o_orderpriority, UNNEST(lines) AS item FROM order_lines) AS items
WHERE item.shipmode IN ('MAIL', 'SHIP')
  AND item.commitdate < item.receiptdate
  AND item.shipdate < item.commitdate
  AND item.receiptdate >= DATE '1994-01-01'
  AND item.receiptdate < DATE '1995-01-01'
GROUP BY item.shipmode;

-- N4
SELECT array_length(samples) AS n, COUNT(*) AS parents,
       COUNT(list_sum(samples)) AS with_sum, SUM(list_sum(samples)) AS total
FROM ragged
GROUP BY array_length(samples);

-- N5
SELECT id % 8 AS shape, COUNT(*) AS positions, COUNT(sample) AS present_samples,
       COUNT(weight) AS present_weights, SUM(sample * weight) AS weighted_sum
FROM (SELECT id, UNNEST(samples) AS sample, UNNEST(weights) AS weight FROM ragged) AS pairs
GROUP BY id % 8;

-- N6
SELECT COUNT(*) AS pushes, COUNT(DISTINCT repo.id) AS repositories, COUNT(org.id) AS org_pushes
FROM events
WHERE event_type = 'PushEvent' AND payload.ref = 'refs/heads/main';

-- N7
SELECT merged, COUNT(*) AS applied, COUNT(DISTINCT label.id) AS labels
FROM (
    SELECT payload.pull_request.merged AS merged, UNNEST(payload.pull_request.labels) AS label
    FROM events
    WHERE event_type = 'PullRequestEvent'
) AS requests
GROUP BY merged;
