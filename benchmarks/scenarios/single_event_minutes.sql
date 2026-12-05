-- ordered: false
SELECT count() AS minute_count
FROM (
    SELECT toStartOfInterval(ts, INTERVAL 1 MINUTE) AS minute_start
    FROM events
    WHERE event_type = 'event_07'
    GROUP BY minute_start
    HAVING count() = 1
) AS isolated_minutes
