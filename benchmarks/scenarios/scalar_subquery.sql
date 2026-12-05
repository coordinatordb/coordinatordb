-- ordered: false
SELECT count() AS row_count, avg(value) AS average_value
FROM events
WHERE value > (SELECT avg(id) * 100 FROM users)
