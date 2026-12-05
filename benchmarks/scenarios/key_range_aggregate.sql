-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE id >= 100 AND id < 10100
