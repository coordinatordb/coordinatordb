-- ordered: true
SELECT region, sum(toUInt64(extract(name, '[0-9]+$'))) AS id_sum
FROM users
GROUP BY region
ORDER BY region
