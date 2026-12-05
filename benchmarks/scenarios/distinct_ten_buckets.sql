-- ordered: false
SELECT uniqExact(floor(value / 100)) AS distinct_values
FROM events
