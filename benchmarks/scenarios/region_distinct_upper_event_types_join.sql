-- ordered: true
SELECT u.region, count(DISTINCT upper(e.event_type)) AS distinct_upper_types, count(*) AS cnt
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.value >= 250
GROUP BY u.region
ORDER BY u.region ASC
