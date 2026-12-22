-- ordered: false
SELECT count() AS row_count, avg(value) AS average_value, max(value) AS max_value
FROM events
WHERE value > (SELECT min(id) * 980.0 FROM users)
  AND value < (SELECT min(id) * 995.0 FROM users)
