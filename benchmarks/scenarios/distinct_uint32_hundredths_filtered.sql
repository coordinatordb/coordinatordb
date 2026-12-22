-- ordered: true
SELECT uniqExact(toUInt32(floor(value * 100))) AS distinct_u32
FROM events
WHERE value >= 100
