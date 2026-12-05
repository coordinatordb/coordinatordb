-- ordered: true
SELECT toDate(e.ts) AS day, uniqExact(u.region) AS active_regions
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 995
GROUP BY day
ORDER BY day
