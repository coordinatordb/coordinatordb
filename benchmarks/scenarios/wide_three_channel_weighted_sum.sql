-- ordered: false
SELECT
    sum(v01 * 0.25 + v05 * 0.5 + v10 * 0.25) AS first_weighted,
    avg(abs(v19 - v01) + abs(v15 - v05)) AS avg_total_delta
FROM wide_events
