-- ordered: true
SELECT CAST(floor(id / 4096.0) AS BIGINT) AS chunk,
       count(*) AS row_count,
       avg(value) AS avg_value,
       min(value) AS min_value,
       max(value) AS max_value
FROM events
GROUP BY chunk
ORDER BY chunk
LIMIT 100
