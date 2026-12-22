-- ordered: true
SELECT count() AS active_buckets,
       max(peak_id) AS global_max_id,
       avg(avg_v05) AS mean_of_avgs
FROM (
    SELECT id % 60000 AS bucket,
           max(id) AS peak_id,
           avg(v05) AS avg_v05
    FROM wide_events
    WHERE v01 >= 500
    GROUP BY bucket
) AS buckets
