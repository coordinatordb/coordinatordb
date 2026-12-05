-- ordered: false
SELECT uniqExact(value) AS distinct_values
FROM (
    SELECT value FROM events
    UNION ALL
    SELECT value FROM events
) AS repeated_events
