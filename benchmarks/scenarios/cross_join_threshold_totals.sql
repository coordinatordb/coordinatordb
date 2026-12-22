-- ordered: true
SELECT
    t.threshold,
    sum(CASE WHEN e.value >= t.threshold THEN 1 ELSE 0 END) AS qualifying_count,
    sum(CASE WHEN e.value >= t.threshold THEN e.value ELSE 0.0 END) AS qualifying_total
FROM events AS e
CROSS JOIN (
    SELECT id * 150 AS threshold FROM users WHERE id <= 6
) AS t
GROUP BY t.threshold
ORDER BY t.threshold
