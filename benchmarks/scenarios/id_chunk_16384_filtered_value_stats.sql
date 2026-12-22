-- ordered: true
SELECT CAST(floor(id / 16384.0) AS BIGINT) AS chunk,
       count(*) AS row_count,
       sum(value) AS total_value,
       avg(value) AS avg_value
FROM events
WHERE value >= 500
GROUP BY chunk
ORDER BY chunk
LIMIT 100
