-- ordered: true
SELECT
    tupleElement(sample, 1) AS channel,
    quantileExact(0.9)(tupleElement(sample, 2)) AS p90,
    avg(tupleElement(sample, 2)) AS avg_val
FROM (
    SELECT arrayJoin([('ch01', v01), ('ch06', v06), ('ch12', v12), ('ch19', v19)]) AS sample
    FROM wide_events
) AS readings
GROUP BY channel
ORDER BY channel
