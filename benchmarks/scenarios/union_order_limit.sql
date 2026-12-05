-- ordered: true
SELECT id, score, origin
FROM (
    SELECT id, value AS score, 'events' AS origin
    FROM events
    WHERE value >= 800
    UNION ALL
    SELECT id, v05 AS score, 'wide' AS origin
    FROM wide_events
    WHERE v05 >= 800
) AS candidates
ORDER BY score DESC, id ASC, origin ASC
LIMIT 1000
