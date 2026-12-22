-- ordered: true
SELECT
    tupleElement(sample, 1) AS channel,
    count() AS cnt,
    sum(tupleElement(sample, 2)) AS total_val,
    min(tupleElement(sample, 2)) AS min_val,
    max(tupleElement(sample, 2)) AS max_val
FROM (
    SELECT arrayJoin([(1, v01), (5, v05), (10, v10), (15, v15), (19, v19)]) AS sample
    FROM wide_events
) AS readings
GROUP BY channel
ORDER BY channel
