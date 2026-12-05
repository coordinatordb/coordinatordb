-- ordered: true
SELECT event_type, avg(recent_events) AS average_count, max(recent_events) AS peak_count
FROM (
    SELECT event_type, count() OVER (
        PARTITION BY user_id ORDER BY toUnixTimestamp(ts)
        RANGE BETWEEN 604800 PRECEDING AND CURRENT ROW
    ) AS recent_events
    FROM events
) AS user_activity
GROUP BY event_type
ORDER BY event_type
