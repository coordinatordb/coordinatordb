-- ordered: false
SELECT sum(toUInt64(splitByChar('_', label)[3])) AS user_id_sum
FROM (
    SELECT concat(event_type, '_', toString(user_id)) AS label
    FROM events
) AS labeled_events
