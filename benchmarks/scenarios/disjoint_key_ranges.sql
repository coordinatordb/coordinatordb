-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE (id >= 100 AND id < 600)
   OR (id >= 50000 AND id < 50500)
   OR (id >= 99000 AND id < 99500)
