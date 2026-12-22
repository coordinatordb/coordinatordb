-- ordered: true
SELECT
    event_type,
    countIf(value >= 800.0) AS high_cnt,
    sumIf(value, value >= 800.0) AS high_sum,
    countIf(value < 200.0) AS low_cnt,
    sumIf(value, value < 200.0) AS low_sum
FROM events
GROUP BY event_type
ORDER BY event_type ASC
