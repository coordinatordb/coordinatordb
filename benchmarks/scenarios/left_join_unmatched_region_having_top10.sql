-- ordered: true
SELECT CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region_label,
       count() AS row_count,
       avg(e.value) AS avg_value
FROM events AS e
LEFT JOIN (
    SELECT id, region
    FROM users
    WHERE id <= 5000
) AS u ON e.user_id = u.id
WHERE e.value >= 650
GROUP BY region_label
HAVING count() >= 1000
ORDER BY row_count DESC, region_label ASC
LIMIT 10
