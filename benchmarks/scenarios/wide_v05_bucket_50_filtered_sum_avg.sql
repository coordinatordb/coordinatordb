-- ordered: true
SELECT CAST(floor(v05 / 50.0) AS BIGINT) AS bucket,
       count(*) AS row_count,
       sum(v06) AS sum_v06,
       avg(v07) AS avg_v07
FROM wide_events
WHERE v01 >= 250
GROUP BY bucket
ORDER BY bucket
