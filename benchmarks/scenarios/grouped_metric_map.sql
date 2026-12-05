-- ordered: true
SELECT day, tupleElement(counts, 1) AS event_types, tupleElement(counts, 2) AS event_counts
FROM (
    SELECT toDate(ts) AS day, sumMapWithOverflow([event_type], [toUInt64(1)]) AS counts
    FROM events
    GROUP BY day
) AS daily_counts
ORDER BY day
