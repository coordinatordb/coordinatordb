-- ordered: false
SELECT uniqExactMerge(value_state) AS distinct_values
FROM (
    SELECT toDate(ts) AS day, event_type, uniqExactState(value) AS value_state
    FROM events
    GROUP BY day, event_type
) AS daily_states
