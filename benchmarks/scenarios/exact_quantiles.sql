-- ordered: false
SELECT quantilesExact(0.5, 0.9, 0.99)(value) AS value_quantiles
FROM events
