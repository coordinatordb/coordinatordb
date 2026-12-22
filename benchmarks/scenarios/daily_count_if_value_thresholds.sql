-- ordered: true
SELECT
    toDate(ts) AS day,
    countIf(value >= 750.0) AS q4_cnt,
    countIf(value <= 250.0) AS q1_cnt,
    sumIf(value, value >= 750.0) AS q4_sum
FROM events
GROUP BY day
ORDER BY day ASC
LIMIT 30
