-- ordered: false
SELECT
    countIf(v10 < least(v01, v19) OR v10 > greatest(v01, v19)) AS mid_outside,
    countIf(v05 >= least(v01, v10) AND v05 <= greatest(v01, v10)) AS early_inside,
    countIf(abs(v10 - v01) < abs(v18 - v10)) AS closer_to_start
FROM wide_events
