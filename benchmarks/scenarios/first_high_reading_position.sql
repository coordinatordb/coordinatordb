-- ordered: true
SELECT arrayFirstIndex(v -> v >= 750, [v01, v06, v12, v19]) AS first_position,
       count() AS row_count
FROM wide_events
GROUP BY first_position
ORDER BY first_position
