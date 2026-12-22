-- ordered: true
SELECT
    count(DISTINCT CAST(floor(value * 10) AS INTEGER)) AS distinct_tenths
FROM events
WHERE value >= 250
