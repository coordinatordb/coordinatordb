-- ordered: true
SELECT CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region_label,
       count(*) AS cnt,
       avg(e.value) AS avg_val
FROM events e
LEFT JOIN users u ON e.user_id = u.id
WHERE e.event_type = 'event_05' OR e.event_type = 'event_11' OR e.event_type = 'event_17'
GROUP BY region_label
ORDER BY region_label ASC
