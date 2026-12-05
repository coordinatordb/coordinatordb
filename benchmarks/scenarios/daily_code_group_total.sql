-- ordered: false
SELECT count() AS group_count
FROM (
    SELECT toDate(ts) AS day, toFixedString(event_type, 8) AS event_code
    FROM events
    GROUP BY day, event_code
) AS code_groups
