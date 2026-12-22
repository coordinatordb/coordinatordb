-- ordered: true
SELECT CAST(floor(id / 65536.0) AS BIGINT) AS chunk,
       count(*) AS row_count,
       sum(value) AS total_value,
       min(value) AS min_value,
       max(value) AS max_value
FROM events
GROUP BY chunk
ORDER BY chunk
