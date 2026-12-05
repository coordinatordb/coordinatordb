-- ordered: false
SELECT uniqExactMerge(value_state) AS distinct_values
FROM (
    SELECT event_type, uniqExactState(value) AS value_state
    FROM events
    GROUP BY event_type
) AS type_states
