-- ordered: false
SELECT count(*) AS outside_count, avg(v10) AS avg_mid, sum(v01) AS total_first
FROM wide_events
WHERE v10 < least(v01, v19) OR v10 > greatest(v01, v19)
