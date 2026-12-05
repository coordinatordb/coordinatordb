-- ordered: false
SELECT countIf(abs(v10 - v01) < abs(v19 - v01)) AS middle_closer,
       countIf(abs(v19 - v01) < abs(v10 - v01)) AS last_closer
FROM wide_events
