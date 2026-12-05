-- ordered: false
SELECT uniqExact(tuple(user_id, value)) AS user_value_pairs
FROM events
