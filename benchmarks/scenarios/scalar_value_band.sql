-- ordered: false
SELECT count() AS event_count, coalesce(sum(value), 0.0) AS total_value
FROM events
WHERE value >= (SELECT quantileExact(0.1)(v01) FROM wide_events)
  AND value <= (SELECT quantileExact(0.9)(v19) FROM wide_events)
