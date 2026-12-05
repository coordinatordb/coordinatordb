-- ordered: false
SELECT countIf(value < 10) AS low_count, countIf(value >= 990) AS high_count
FROM events
