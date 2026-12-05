-- ordered: true
SELECT id, (v01 + v10 + v19) / 3 AS mean_reading
FROM wide_events
ORDER BY mean_reading DESC, id
LIMIT 20
