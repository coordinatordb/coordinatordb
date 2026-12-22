-- ordered: true
SELECT
    event_type,
    toFloat32(floor(value / 100)) AS f32_bucket,
    count() AS cnt,
    sum(value) AS total_val
FROM events
GROUP BY event_type, f32_bucket
ORDER BY event_type ASC, f32_bucket ASC
LIMIT 100
