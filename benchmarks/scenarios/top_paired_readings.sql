-- ordered: true
SELECT id, greatest(v01, v19) AS peak_reading
FROM wide_events
ORDER BY peak_reading DESC, id
LIMIT 20
