-- ordered: true
SELECT u.region, count(*) AS cnt, sum(e.value) AS total_value
FROM (
    SELECT user_id, value FROM events WHERE value < 50
    UNION ALL
    SELECT user_id, value FROM events WHERE value >= 475 AND value < 525
    UNION ALL
    SELECT user_id, value FROM events WHERE value >= 950
) AS e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
