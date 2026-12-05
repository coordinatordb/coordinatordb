-- ordered: true
SELECT id, L2Distance([v01, v02, v03], [125.0, 375.0, 625.5]) AS distance
FROM wide_events
ORDER BY distance, id
LIMIT 100
