-- ordered: true
SELECT count() AS in_band_rows,
       avg(v01) AS avg_v01
FROM wide_events
WHERE arrayAll(v -> v >= 150 AND v < 850, [v01, v02, v03, v04])
