-- ordered: true
SELECT id, v01, v02, v03, v04
FROM wide_events
WHERE v02 >= 940
ORDER BY id DESC
