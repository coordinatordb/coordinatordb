-- ordered: false
SELECT count() AS row_count, sum(e.value) AS total_value
FROM events AS e
LEFT SEMI JOIN (
    SELECT user_id
    FROM events
    WHERE event_type = 'event_07'
) AS m ON e.user_id = m.user_id
