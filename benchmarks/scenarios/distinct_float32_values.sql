-- ordered: false
SELECT uniqExact(toFloat32(value)) AS distinct_values
FROM events
