-- ordered: true
SELECT span_days, count() AS user_count
FROM (
    SELECT user_id, dateDiff('day', min(ts), max(ts)) AS span_days
    FROM events
    GROUP BY user_id
) AS user_spans
GROUP BY span_days
ORDER BY span_days
