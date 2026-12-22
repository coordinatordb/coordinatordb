-- ordered: true
SELECT event_type,
       sum(toUInt64(splitByChar('_', label)[3])) AS user_sum
FROM (
    SELECT event_type,
           concat(event_type, '_', toString(user_id)) AS label
    FROM events
    WHERE value >= 400
) AS labeled_events
GROUP BY event_type
ORDER BY event_type ASC
