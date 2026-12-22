-- ordered: true
SELECT
    e.id % 16 AS bucket,
    count(*) AS peak_cnt,
    sum(e.v05) AS sum_v05
FROM wide_events AS e
INNER JOIN (
    SELECT id % 256 AS mod_id, max(v01) AS max_v01
    FROM wide_events
    GROUP BY id % 256
) AS p ON e.id % 256 = p.mod_id AND e.v01 = p.max_v01
GROUP BY bucket
ORDER BY bucket ASC
