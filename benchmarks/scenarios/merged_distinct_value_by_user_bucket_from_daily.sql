-- ordered: true
SELECT user_bucket, uniqExactMerge(value_state) AS distinct_values
FROM (
    SELECT user_id % 16 AS user_bucket, toDate(ts) AS day, uniqExactState(value) AS value_state
    FROM events
    WHERE value >= 100
    GROUP BY user_bucket, day
) AS daily_states
GROUP BY user_bucket
ORDER BY user_bucket ASC
