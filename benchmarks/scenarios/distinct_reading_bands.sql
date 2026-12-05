-- ordered: true
SELECT length(arrayDistinct([floor(v01 / 250), floor(v10 / 250), floor(v19 / 250)])) AS band_count,
       count() AS row_count
FROM wide_events
GROUP BY band_count
ORDER BY band_count
