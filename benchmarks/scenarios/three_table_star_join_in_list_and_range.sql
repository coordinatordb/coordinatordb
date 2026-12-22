-- ordered: true
SELECT u.region AS region,
       count() AS matched_rows,
       avg(e.value + w.v01) AS avg_combined,
       max(w.v19) AS max_v19
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.event_type IN ('event_01', 'event_05', 'event_10', 'event_15')
  AND e.value >= 500
  AND w.v01 < 600
GROUP BY u.region
ORDER BY region
