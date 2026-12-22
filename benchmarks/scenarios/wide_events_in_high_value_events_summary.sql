-- ordered: true
SELECT count() AS matched_rows,
       avg(v01) AS avg_v01,
       max(v10) AS max_v10,
       min(v19) AS min_v19
FROM wide_events
WHERE id IN (
    SELECT id FROM events WHERE value >= 999.0
)
