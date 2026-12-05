-- ordered: false
SELECT countIf(floor(v01 / 100) = floor(v10 / 100)) AS same_band_count
FROM wide_events
