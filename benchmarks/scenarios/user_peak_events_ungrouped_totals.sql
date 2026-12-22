-- ordered: false
SELECT
    count(*) AS peak_count,
    sum(e.value) AS peak_sum,
    avg(e.value) AS peak_avg
FROM events AS e
INNER JOIN (
    SELECT user_id, max(value) AS peak_val
    FROM events
    GROUP BY user_id
) AS peaks ON e.user_id = peaks.user_id AND e.value = peaks.peak_val
