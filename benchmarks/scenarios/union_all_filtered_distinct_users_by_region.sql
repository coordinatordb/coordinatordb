-- ordered: true
SELECT u.region, count(DISTINCT e.user_id) AS distinct_users, count(*) AS cnt
FROM (
    SELECT user_id, value FROM events WHERE value < 100
    UNION ALL
    SELECT user_id, value FROM events WHERE value >= 900
) AS e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
