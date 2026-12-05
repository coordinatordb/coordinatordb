-- ordered: false
SELECT uniqExact(value) AS distinct_values
FROM events
WHERE event_type = 'event_07'
