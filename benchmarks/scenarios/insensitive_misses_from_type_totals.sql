-- ordered: false
SELECT coalesce(sumIf(type_count, positionCaseInsensitive(event_type, 'T_9') > 0), 0) AS event_count
FROM (
    SELECT event_type, count() AS type_count
    FROM events
    GROUP BY event_type
) AS type_counts
