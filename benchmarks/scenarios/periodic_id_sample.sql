-- ordered: false
SELECT avg(value) AS sampled_average
FROM events
WHERE id % 100 = 1
