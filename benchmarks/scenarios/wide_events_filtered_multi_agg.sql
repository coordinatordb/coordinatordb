-- ordered: false
SELECT count() AS row_count,
       sum(v03) AS sum_v03,
       avg(v04) AS avg_v04,
       min(v05) AS min_v05,
       max(v06) AS max_v06
FROM wide_events
WHERE v01 >= 500 AND v02 < 500
