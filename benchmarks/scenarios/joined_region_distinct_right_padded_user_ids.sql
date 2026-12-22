-- ordered: true
SELECT u.region, uniqExact(rightPad(toString(e.user_id), 7, 'x')) AS distinct_codes
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.value >= 850
GROUP BY u.region
ORDER BY u.region ASC
