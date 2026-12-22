-- ordered: true
SELECT CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region_label,
       count(DISTINCT e.event_type) AS types,
       count(*) AS cnt
FROM events e
LEFT JOIN users u ON e.user_id = u.id
WHERE e.value >= 600
GROUP BY region_label
ORDER BY region_label ASC
