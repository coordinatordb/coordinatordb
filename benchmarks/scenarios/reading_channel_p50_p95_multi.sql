-- ordered: true
SELECT
    tupleElement(sample, 1) AS channel,
    quantileExact(0.5)(tupleElement(sample, 2)) AS p50,
    quantileExact(0.95)(tupleElement(sample, 2)) AS p95
FROM (
    SELECT arrayJoin([(1, v01), (10, v10), (19, v19)]) AS sample
    FROM wide_events
) AS readings
GROUP BY channel
ORDER BY channel
