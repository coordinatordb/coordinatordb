-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE ts >= toDateTime('2024-01-08 00:00:00')
  AND ts < toDateTime('2024-01-15 00:00:00')
