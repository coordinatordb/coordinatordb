-- ordered: true
SELECT id, least(v01, v10, v19) AS lowest_reading
FROM wide_events
ORDER BY lowest_reading, id
LIMIT 20
