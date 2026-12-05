-- ordered: true
SELECT e.event_type AS event_type, count() AS peak_count, sum(e.id) AS peak_id_sum
FROM events AS e
INNER JOIN (
    SELECT user_id, max(value) AS peak_value
    FROM events
    GROUP BY user_id
) AS peaks ON e.user_id = peaks.user_id AND e.value = peaks.peak_value
GROUP BY e.event_type
ORDER BY event_type
