-- ordered: false
SELECT count() AS alarm_rows, coalesce(sum(v01), 0.0) AS primary_total
FROM wide_events
WHERE mapContains(map('primary', v01, if(v19 >= 900, 'alarm', 'normal'), v19), 'alarm')
