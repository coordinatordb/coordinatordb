-- ordered: true
SELECT id % 8 AS bucket,
       count(*) AS matched_rows,
       avg(v06) AS avg_v06,
       sum(v07) AS sum_v07
FROM wide_events
WHERE v01 NOT BETWEEN 200 AND 800
  AND v02 NOT BETWEEN 350 AND 750
GROUP BY id % 8
ORDER BY bucket
