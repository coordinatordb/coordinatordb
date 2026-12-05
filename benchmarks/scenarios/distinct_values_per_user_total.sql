-- ordered: false
SELECT coalesce(sum(distinct_values), 0) AS user_value_pairs
FROM (
    SELECT user_id, uniqExact(value) AS distinct_values
    FROM events
    GROUP BY user_id
) AS user_counts
