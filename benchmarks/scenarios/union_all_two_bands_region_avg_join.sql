-- ordered: true
SELECT u.region, count(*) AS cnt, sum(e.value) AS total_value, avg(e.value) AS avg_value
FROM (
    SELECT user_id, value FROM events WHERE value < 150
    UNION ALL
    SELECT user_id, value FROM events WHERE value >= 850
) AS e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
