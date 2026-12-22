-- ordered: true
SELECT CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region_label,
       count() AS row_count,
       count(DISTINCT e.event_type) AS distinct_types
FROM events AS e
LEFT JOIN (
    SELECT id, region
    FROM users
    WHERE id <= 5000
) AS u ON e.user_id = u.id
WHERE e.value >= 700
GROUP BY region_label
ORDER BY region_label
