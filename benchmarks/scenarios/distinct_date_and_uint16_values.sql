-- ordered: true
SELECT
    uniqExact(toUInt16(floor(value * 10))) AS distinct_u16,
    uniqExact(toDate(ts)) AS distinct_days
FROM events
