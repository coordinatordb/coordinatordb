-- ordered: false
SELECT coalesce(sum(value), 0.0) AS total_value
FROM events
WHERE value < 10 OR value >= 990
