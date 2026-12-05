-- ordered: true
SELECT event_type, uniqExactMerge(value_state) AS distinct_values
FROM (
    SELECT toDate(ts) AS day, event_type, uniqExactState(value) AS value_state
    FROM events
    GROUP BY day, event_type
) AS daily_states
GROUP BY event_type
ORDER BY event_type
