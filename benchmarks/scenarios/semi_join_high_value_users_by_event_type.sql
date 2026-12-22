-- ordered: true
SELECT
    e.event_type,
    count() AS cnt,
    sum(e.value) AS total_value
FROM events AS e
LEFT SEMI JOIN (
    SELECT user_id
    FROM events
    WHERE value >= 995
) AS m ON e.user_id = m.user_id
GROUP BY e.event_type
ORDER BY e.event_type ASC
