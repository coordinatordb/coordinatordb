-- ordered: true
SELECT uniqExact(user_id, value) AS pairs
FROM events
