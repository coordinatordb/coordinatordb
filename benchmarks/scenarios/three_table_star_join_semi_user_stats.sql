-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       avg(e.value + w.v05) AS avg_combined
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE u.id IN (
    SELECT user_id FROM events WHERE value >= 999.0
)
GROUP BY u.region
ORDER BY region
