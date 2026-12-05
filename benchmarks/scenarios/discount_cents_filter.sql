-- ordered: true
SELECT event_type, count() AS event_count, toFloat64(sum(discounted_cents)) / 100 AS total_price
FROM (
    SELECT event_type, toUInt64(toUInt32(value)) * 85 AS discounted_cents
    FROM events
) AS prices
WHERE discounted_cents >= 37525
GROUP BY event_type
ORDER BY event_type
