-- ordered: true
SELECT CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region,
       count() AS row_count,
       sum(e.value) AS total_value
FROM events AS e
LEFT JOIN (
    SELECT name, region
    FROM users
    WHERE id <= 50000
) AS u ON concat('user_', toString(e.user_id)) = u.name
WHERE e.value >= 500
GROUP BY CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END
ORDER BY region
