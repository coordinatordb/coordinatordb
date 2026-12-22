-- ordered: false
SELECT count() AS row_count, sum(e.value) AS event_value_sum, avg(m.matched_value) AS matched_value_avg
FROM events AS e
INNER JOIN (
    SELECT user_id, event_type, value AS matched_value
    FROM events
    WHERE id <= 30000
) AS m ON e.user_id = m.user_id AND e.event_type = m.event_type
