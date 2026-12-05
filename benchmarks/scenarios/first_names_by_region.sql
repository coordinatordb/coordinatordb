-- ordered: true
SELECT region, groupArraySorted(3)(name) AS first_names
FROM users
GROUP BY region
ORDER BY region
