-- ordered: true
SELECT e.event_type AS event_type, count() AS row_count, sum(e.id) AS event_id_sum, sum(m.matched_id) AS matched_id_sum
FROM events AS e
INNER JOIN (
    SELECT id AS matched_id, user_id, event_type
    FROM events
    WHERE id <= 30000
) AS m ON e.user_id = m.user_id AND e.event_type = m.event_type
GROUP BY e.event_type
ORDER BY event_type
