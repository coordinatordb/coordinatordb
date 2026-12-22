-- ordered: true
SELECT u.region, count(*) AS cnt, sum(e.value) AS total_value
FROM (
    SELECT user_id, value FROM events WHERE event_type = 'event_03'
    UNION ALL
    SELECT user_id, value FROM events WHERE event_type = 'event_06'
    UNION ALL
    SELECT user_id, value FROM events WHERE event_type = 'event_09'
    UNION ALL
    SELECT user_id, value FROM events WHERE event_type = 'event_12'
) AS e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
