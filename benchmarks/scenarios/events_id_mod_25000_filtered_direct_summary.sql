-- ordered: true
SELECT count() AS active_buckets,
       avg(bucket_sum) AS avg_bucket_sum,
       max(bucket_max) AS global_peak
FROM (
    SELECT id % 25000 AS bucket,
           sum(value) AS bucket_sum,
           max(value) AS bucket_max
    FROM events
    WHERE value >= 600
    GROUP BY bucket
) AS summary
