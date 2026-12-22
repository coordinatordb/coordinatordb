-- ordered: true
SELECT
    p.region,
    count(*) AS peak_events,
    sum(e.value) AS peak_value_sum
FROM events AS e
INNER JOIN (
    SELECT e2.user_id, u.region, max(e2.value) AS peak_val
    FROM events AS e2
    INNER JOIN users AS u ON e2.user_id = u.id
    GROUP BY e2.user_id, u.region
) AS p ON e.user_id = p.user_id AND e.value = p.peak_val
GROUP BY p.region
ORDER BY p.region ASC
