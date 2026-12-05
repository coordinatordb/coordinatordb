-- ordered: true
SELECT toUInt8(event_type >= 'event_31') AS cohort, uniqExact(value) AS distinct_values
FROM events
GROUP BY cohort
ORDER BY cohort
