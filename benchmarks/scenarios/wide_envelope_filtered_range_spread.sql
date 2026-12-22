-- ordered: false
SELECT
    count() AS extreme_rows,
    avg(greatest(v01, v19) - least(v01, v19)) AS avg_span
FROM wide_events
WHERE (v10 < least(v01, v19) OR v10 > greatest(v01, v19)) AND abs(v19 - v01) >= 200.0
