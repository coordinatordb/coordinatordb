-- ordered: true
SELECT id % 50000 AS bucket,
       count() AS row_count,
       max(id) AS max_id,
       max(v01) AS max_v01
FROM wide_events
WHERE v02 >= 500
GROUP BY bucket
ORDER BY max_id DESC, bucket ASC
LIMIT 30
