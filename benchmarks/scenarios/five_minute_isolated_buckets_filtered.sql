-- ordered: false
SELECT count() AS bucket_count
FROM (
    SELECT toStartOfInterval(ts, INTERVAL 5 MINUTE) AS bucket
    FROM events
    WHERE event_type = 'event_11' AND value >= 800
    GROUP BY bucket
    HAVING count() = 1
) AS isolated
