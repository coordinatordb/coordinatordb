-- ordered: false
SELECT count() AS row_count,
       sum(CASE WHEN e.event_key > 0 THEN 1 ELSE 0 END) AS event_count,
       sum(CASE WHEN w.wide_key > 0 THEN 1 ELSE 0 END) AS wide_count
FROM (SELECT id AS event_key FROM events WHERE id % 7 < 4) AS e
FULL OUTER JOIN (SELECT id AS wide_key FROM wide_events WHERE id % 5 < 3) AS w
    ON e.event_key = w.wide_key
