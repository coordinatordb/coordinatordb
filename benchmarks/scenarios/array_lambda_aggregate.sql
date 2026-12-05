-- ordered: false
SELECT sum(arrayCount(v -> v >= 500, [v01, v02, v03, v04])) AS qualifying_values
FROM wide_events
