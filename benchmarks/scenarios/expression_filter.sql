-- ordered: false
SELECT count() AS row_count, avg(value * 0.5 + user_id % 17) AS average_score
FROM events
WHERE (value + id % 100) > 500000 AND user_id % 3 = 0
