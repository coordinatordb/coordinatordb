-- ordered: false
SELECT coalesce(sumIf(type_count, endsWith(event_type, '7')), 0) AS event_count
FROM (
    SELECT event_type, count() AS type_count
    FROM events
    GROUP BY event_type
) AS type_counts
