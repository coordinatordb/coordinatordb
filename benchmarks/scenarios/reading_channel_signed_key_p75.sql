-- ordered: true
SELECT
    tupleElement(sample, 1) AS channel,
    quantileExact(0.75)(tupleElement(sample, 2)) AS p75
FROM (
    SELECT arrayJoin([(-1, v01), (0, v10), (1, v19)]) AS sample
    FROM wide_events
) AS readings
GROUP BY channel
ORDER BY channel
