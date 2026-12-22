-- ordered: true
SELECT toDate(e.ts) AS day,
       CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region_label,
       count() AS row_count,
       sum(e.value) AS total_value
FROM events AS e
LEFT JOIN (
    SELECT id, region
    FROM users
    WHERE id <= 5000
) AS u ON e.user_id = u.id
WHERE e.value >= 750
GROUP BY day, region_label
ORDER BY day, region_label
