-- ordered: false
SELECT countIf(v01 >= 900) AS high_first,
       countIf(v10 >= 900) AS high_middle,
       countIf(v19 >= 900) AS high_last
FROM wide_events
