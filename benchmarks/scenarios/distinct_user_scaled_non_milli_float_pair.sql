-- ordered: true
SELECT uniqExact(user_id, value / 7.0) AS pairs
FROM events
WHERE value < 250
