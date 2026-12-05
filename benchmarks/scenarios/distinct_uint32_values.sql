-- ordered: false
SELECT uniqExact(toUInt32(round(value * 1000))) AS distinct_values
FROM events
