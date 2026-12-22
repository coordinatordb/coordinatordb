-- ordered: true
SELECT user_id, recency_rank, id, ts, value
FROM (
    SELECT user_id, id, ts, value,
           row_number() OVER (PARTITION BY user_id ORDER BY ts DESC, id DESC) AS recency_rank
    FROM events
    WHERE user_id <= 500
) AS ranked_events
WHERE recency_rank <= 3
ORDER BY user_id, recency_rank
