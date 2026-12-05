-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE bitAnd(id, 255) IN (0, 17, 128)
