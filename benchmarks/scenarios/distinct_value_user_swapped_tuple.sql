-- ordered: true
SELECT uniqExact(tuple(value, user_id)) AS pairs
FROM events
WHERE value >= 500
