-- ordered: true
SELECT id - ((id - 1) % 1000) AS block_start_id,
       max(v01) AS first_peak, max(v10) AS middle_peak, max(v19) AS last_peak
FROM wide_events
GROUP BY block_start_id
ORDER BY block_start_id
