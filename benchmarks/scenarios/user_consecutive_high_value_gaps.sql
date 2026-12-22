-- ordered: true
SELECT user_id, avg(toFloat64(id - prev_id)) AS avg_id_gap, count() AS gap_count
FROM (
    SELECT user_id, id,
           lag(id, 1, toUInt64(0)) OVER (PARTITION BY user_id ORDER BY id) AS prev_id
    FROM events
    WHERE user_id <= 500 AND value >= 950
) AS lagged
WHERE prev_id > 0
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 100
