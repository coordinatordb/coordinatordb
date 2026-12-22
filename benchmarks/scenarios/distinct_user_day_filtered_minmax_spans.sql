-- ordered: true
SELECT span_days, count() AS user_count
FROM (
    SELECT user_id, dateDiff('day', min(day), max(day)) AS span_days
    FROM (
        SELECT DISTINCT user_id, toDate(ts) AS day
        FROM events
        WHERE value >= 400
    ) AS user_days
    GROUP BY user_id
) AS user_spans
GROUP BY span_days
ORDER BY span_days ASC
