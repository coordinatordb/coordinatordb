-- ordered: false
SELECT uniqExactMerge(value_state) AS distinct_values
FROM (
    SELECT event_type, uniqExactState(value) AS value_state
    FROM events
    WHERE value >= 500
    GROUP BY event_type
) AS filtered_states
