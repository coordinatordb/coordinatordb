-- ordered: false
SELECT tupleElement(counts, 1) AS event_types, tupleElement(counts, 2) AS event_counts
FROM (
    SELECT sumMapWithOverflow([event_type], [toUInt64(1)]) AS counts
    FROM events
) AS totals
