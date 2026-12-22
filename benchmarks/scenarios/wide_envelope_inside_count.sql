-- ordered: false
SELECT count(*) AS inside_count
FROM wide_events
WHERE v10 >= least(v01, v19) AND v10 <= greatest(v01, v19)
