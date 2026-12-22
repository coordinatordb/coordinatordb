-- ordered: true
SELECT u.region AS region,
       count(*) AS matched_rows,
       avg(e.value - w.v02) AS avg_diff
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.event_type IN ('event_01', 'event_02', 'event_03') AND w.v02 < 800
GROUP BY u.region
ORDER BY u.region
