-- ordered: false
SELECT avg(span_days) AS average_days
FROM (
    SELECT user_id, dateDiff('day', min(ts), max(ts)) AS span_days
    FROM events
    GROUP BY user_id
) AS user_spans
