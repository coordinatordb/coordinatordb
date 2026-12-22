-- ordered: true
SELECT
    user_id,
    min(event_time - prev_time) AS shortest_gap_seconds,
    countIf(event_time - prev_time <= 3600) AS rapid_repeat_count
FROM (
    SELECT
        user_id,
        toInt64(toUnixTimestamp(ts)) AS event_time,
        lag(toInt64(toUnixTimestamp(ts)), 1, toInt64(0)) OVER (PARTITION BY user_id ORDER BY ts, id) AS prev_time
    FROM events
) AS user_history
WHERE prev_time > 0
GROUP BY user_id
ORDER BY rapid_repeat_count DESC, user_id
LIMIT 100
