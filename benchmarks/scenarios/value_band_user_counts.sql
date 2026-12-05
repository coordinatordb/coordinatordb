-- ordered: true
SELECT toUInt16(floor(value / 50)) AS value_band, uniqExact(user_id) AS user_count
FROM events
GROUP BY value_band
ORDER BY value_band
