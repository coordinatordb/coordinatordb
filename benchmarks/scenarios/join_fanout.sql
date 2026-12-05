-- ordered: true
SELECT e.event_type AS event_type, count() AS row_count,
       sum(e.value) AS total_value, sum(m.matched_value) AS matched_total_value
FROM events AS e
INNER JOIN (
    SELECT user_id, value AS matched_value
    FROM events
    WHERE id <= 30000
) AS m ON e.user_id = m.user_id
GROUP BY e.event_type
ORDER BY e.event_type
