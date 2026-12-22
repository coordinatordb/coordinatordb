-- ordered: true
SELECT
    t.threshold,
    CAST(sum(CASE WHEN e.value >= t.threshold THEN 1 ELSE 0 END) AS BIGINT) AS qualifying_count
FROM events AS e
CROSS JOIN (
    SELECT id * 200 AS threshold FROM users WHERE id <= 4
) AS t
GROUP BY t.threshold
ORDER BY t.threshold
