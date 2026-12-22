-- ordered: true
SELECT event_type, uniqExactMerge(value_state) AS distinct_values
FROM (
    SELECT event_type, toDate(ts) AS day, uniqExactState(value) AS value_state
    FROM events
    GROUP BY event_type, day
) AS daily_states
GROUP BY event_type
ORDER BY event_type
