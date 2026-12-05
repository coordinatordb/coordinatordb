-- ordered: true
SELECT day, tupleElement(counts, 1) AS event_types, tupleElement(counts, 2) AS event_counts
FROM (
    SELECT day, sumMapWithOverflow([event_type], [event_count]) AS counts
    FROM (
        SELECT toDate(ts) AS day, event_type, count() AS event_count
        FROM events
        GROUP BY day, event_type
    ) AS type_counts
    GROUP BY day
) AS daily_counts
ORDER BY day
