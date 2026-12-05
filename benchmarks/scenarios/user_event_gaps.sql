-- ordered: true
SELECT user_id, max(next_time - event_time) AS longest_gap_seconds,
       countIf(next_time - event_time > 21600) AS gaps_over_six_hours
FROM (
    SELECT user_id, toInt64(toUnixTimestamp(ts)) AS event_time,
           lead(toInt64(toUnixTimestamp(ts)), 1, toInt64(0)) OVER (PARTITION BY user_id ORDER BY ts, id) AS next_time
    FROM events
) AS user_timeline
WHERE next_time > 0
GROUP BY user_id
ORDER BY longest_gap_seconds DESC, user_id
LIMIT 100
