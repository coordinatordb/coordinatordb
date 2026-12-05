-- ordered: false
SELECT sum(least(value, 500.0)) AS capped_total
FROM events
