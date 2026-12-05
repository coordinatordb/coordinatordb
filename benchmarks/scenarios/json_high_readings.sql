-- ordered: false
SELECT count() AS high_readings
FROM wide_events
WHERE JSONExtractFloat(concat('{"reading":', toString(v10), '}'), 'reading') >= 900.5
