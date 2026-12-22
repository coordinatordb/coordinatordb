-- ordered: false
SELECT
    avg(greatest(greatest(v01, v06), greatest(v12, v19)) - least(least(v01, v06), least(v12, v19))) AS avg_quad_range
FROM wide_events
