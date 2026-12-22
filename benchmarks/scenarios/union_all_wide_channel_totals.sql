-- ordered: true
SELECT channel, count(*) AS cnt, sum(reading) AS total_val, avg(reading) AS avg_val
FROM (
    SELECT 1 AS channel, v01 AS reading FROM wide_events
    UNION ALL
    SELECT 10 AS channel, v10 AS reading FROM wide_events
    UNION ALL
    SELECT 19 AS channel, v19 AS reading FROM wide_events
) AS channels
GROUP BY channel
ORDER BY channel
