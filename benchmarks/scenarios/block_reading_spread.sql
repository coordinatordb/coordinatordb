-- ordered: true
SELECT id - ((id - 1) % 1000) AS block_start_id,
       max(v01) - min(v01) AS v01_spread,
       avg(v10) AS v10_avg,
       max(v19) AS v19_peak
FROM wide_events
GROUP BY block_start_id
ORDER BY block_start_id
