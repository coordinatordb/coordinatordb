-- ordered: true
SELECT u.region, count(*) AS cnt, sum(e.value) AS total_value
FROM (
    SELECT user_id, value FROM events WHERE value < 80
    UNION ALL
    SELECT user_id, value FROM events WHERE value >= 500 AND value <= 580
    UNION ALL
    SELECT user_id, value FROM events WHERE value > 920
) AS e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
