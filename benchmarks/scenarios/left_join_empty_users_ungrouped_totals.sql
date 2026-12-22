-- ordered: true
SELECT count() AS row_count,
       sum(e.value) AS total_value
FROM events AS e
LEFT JOIN (
    SELECT id, region
    FROM users
    WHERE id = 0
) AS u ON e.user_id = u.id
WHERE e.value >= 500
