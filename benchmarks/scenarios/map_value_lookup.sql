-- ordered: false
SELECT sum(map(toUInt64(1), v01, toUInt64(2), v02)[id % 3 + 1]) AS selected_total
FROM wide_events
