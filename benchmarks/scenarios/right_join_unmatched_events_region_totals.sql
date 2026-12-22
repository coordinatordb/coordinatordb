-- ordered: true
SELECT CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region_label,
       count() AS row_count,
       sum(e.value) AS total_value
FROM (
    SELECT id, region
    FROM users
    WHERE id <= 5000
) AS u
RIGHT JOIN events AS e ON e.user_id = u.id
WHERE e.value >= 700
GROUP BY region_label
ORDER BY region_label
