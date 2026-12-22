-- ordered: true
SELECT id, v03, v07, v11
FROM wide_events
WHERE v03 >= 945
ORDER BY v03 DESC, v07 ASC, id ASC
