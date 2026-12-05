-- ordered: true
SELECT id, v01, v02, v04, v05, v06, v07, v08, v09, v10,
       v11, v12, v13, v14, v15, v16, v17, v18, v19
FROM wide_events
WHERE v01 >= 250 AND v01 < 750
ORDER BY v03 DESC, id ASC
LIMIT 1000
