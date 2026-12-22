-- ordered: true
SELECT count() AS active_buckets,
       avg(max_v04) AS avg_peak_v04,
       min(min_v05) AS global_min_v05
FROM (
    SELECT id % 80000 AS bucket,
           max(v04) AS max_v04,
           min(v05) AS min_v05
    FROM wide_events
    WHERE v01 BETWEEN 200 AND 700
    GROUP BY bucket
) AS bucket_extrema
