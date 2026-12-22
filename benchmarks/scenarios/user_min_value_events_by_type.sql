-- ordered: true
SELECT
    e.event_type,
    count(*) AS min_count,
    sum(e.value) AS min_value_sum
FROM events AS e
INNER JOIN (
    SELECT user_id, min(value) AS min_val
    FROM events
    GROUP BY user_id
) AS mins ON e.user_id = mins.user_id AND e.value = mins.min_val
GROUP BY e.event_type
ORDER BY e.event_type ASC
