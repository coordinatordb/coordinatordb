-- ordered: true
SELECT id,
       v01 + v05 + v10 - v15 - v19 AS net_score
FROM wide_events
WHERE v01 >= 800
ORDER BY net_score DESC, id ASC
LIMIT 50
