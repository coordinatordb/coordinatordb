-- ordered: false
SELECT avg(arraySort([v01, v02, v03, v04, v05])[3]) AS average_median
FROM wide_events
