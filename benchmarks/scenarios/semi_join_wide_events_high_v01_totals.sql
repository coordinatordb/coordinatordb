-- ordered: false
SELECT
    count() AS cnt,
    sum(w.v05) AS sum_v05,
    avg(w.v10) AS avg_v10
FROM wide_events AS w
LEFT SEMI JOIN (
    SELECT id
    FROM events
    WHERE event_type = 'event_01' AND value >= 900
) AS m ON w.id = m.id
