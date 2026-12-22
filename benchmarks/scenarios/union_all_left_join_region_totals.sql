-- ordered: true
SELECT CASE WHEN u.region IS NULL OR u.region = '' THEN 'missing' ELSE u.region END AS region_label,
       count(*) AS cnt,
       sum(e.value) AS total_value
FROM (
    SELECT user_id, value FROM events WHERE value < 120
    UNION ALL
    SELECT user_id, value FROM events WHERE value >= 880
) AS e
LEFT JOIN users u ON e.user_id = u.id
GROUP BY region_label
ORDER BY region_label ASC
