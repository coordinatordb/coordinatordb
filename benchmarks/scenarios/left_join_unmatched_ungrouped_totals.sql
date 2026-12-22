-- ordered: true
SELECT count() AS row_count,
       sum(e.value) AS total_value,
       avg(e.value) AS avg_value
FROM events AS e
LEFT JOIN (
    SELECT id
    FROM users
    WHERE id <= 5000
) AS u ON e.user_id = u.id
WHERE e.value >= 600
