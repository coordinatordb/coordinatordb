-- ordered: false
SELECT uniqExact(user_id, event_type) AS distinct_pairs
FROM events
WHERE value >= 250
