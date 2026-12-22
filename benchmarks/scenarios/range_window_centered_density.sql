-- ordered: true
SELECT event_type,
       avg(nearby_events) AS average_count,
       max(nearby_events) AS peak_count
FROM (
    SELECT event_type,
           count() OVER (
               PARTITION BY user_id ORDER BY toUnixTimestamp(ts)
               RANGE BETWEEN 86400 PRECEDING AND 86400 FOLLOWING
           ) AS nearby_events
    FROM events
) AS user_activity
GROUP BY event_type
ORDER BY event_type
