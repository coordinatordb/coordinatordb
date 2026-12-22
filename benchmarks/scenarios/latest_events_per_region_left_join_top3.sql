-- ordered: true
SELECT region, recency_rank, id, ts, value
FROM (
    SELECT u.region AS region, e.id AS id, e.ts AS ts, e.value AS value,
           row_number() OVER (PARTITION BY u.region ORDER BY e.ts DESC, e.id DESC) AS recency_rank
    FROM events AS e
    LEFT JOIN users AS u ON e.user_id = u.id
    WHERE e.value >= 600
) AS ranked_events
WHERE recency_rank <= 3
ORDER BY region, recency_rank
