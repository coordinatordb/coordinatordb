-- ordered: false
SELECT
    sum((v10 - (v01 + v19) / 2.0) / nullIf(greatest(v01, v19) - least(v01, v19), 0.0)) AS total_centered_ratio,
    avg(abs(v10 - (v01 + v19) / 2.0) / nullIf(v01 + v19, 0.0)) AS avg_norm_error
FROM wide_events
