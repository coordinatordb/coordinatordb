-- ordered: true
SELECT hour_of_day, tupleElement(counts, 1) AS event_types, tupleElement(counts, 2) AS event_counts
FROM (
    SELECT toHour(ts) AS hour_of_day, sumMapWithOverflow([event_type], [toUInt64(1)]) AS counts
    FROM events
    GROUP BY hour_of_day
) AS hourly_counts
ORDER BY hour_of_day
