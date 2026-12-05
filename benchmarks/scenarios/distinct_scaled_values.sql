-- ordered: false
SELECT uniqExact(round(value * 1000)) AS distinct_values
FROM events
