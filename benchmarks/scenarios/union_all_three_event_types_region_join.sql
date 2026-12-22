-- ordered: true
SELECT u.region, count(*) AS cnt, sum(e.value) AS total_value
FROM (
    SELECT user_id, value FROM events WHERE event_type = 'event_01'
    UNION ALL
    SELECT user_id, value FROM events WHERE event_type = 'event_07'
    UNION ALL
    SELECT user_id, value FROM events WHERE event_type = 'event_15'
) AS e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
