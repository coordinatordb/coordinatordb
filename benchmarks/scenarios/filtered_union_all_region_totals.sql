-- ordered: true
SELECT u.region AS region, count() AS row_count, sum(e.value) AS total_value
FROM (
    SELECT user_id, value FROM events WHERE value < 100
    UNION ALL
    SELECT user_id, value FROM events WHERE value >= 900
) AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region
ORDER BY region
