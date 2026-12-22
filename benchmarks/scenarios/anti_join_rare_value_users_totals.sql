-- ordered: false
SELECT
    count() AS cnt,
    sum(e.value) AS total_value
FROM events AS e
LEFT ANTI JOIN (
    SELECT user_id
    FROM events
    WHERE event_type = 'event_03' AND value >= 990
) AS m ON e.user_id = m.user_id
