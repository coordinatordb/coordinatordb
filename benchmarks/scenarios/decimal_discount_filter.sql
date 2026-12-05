-- ordered: true
SELECT event_type, count() AS event_count, toFloat64(sum(discounted_price)) AS total_price
FROM (
    SELECT event_type,
           toDecimal64(toUInt32(value), 0) * toDecimal64('0.85', 2) AS discounted_price
    FROM events
) AS prices
WHERE discounted_price >= toDecimal64('375.25', 2)
GROUP BY event_type
ORDER BY event_type
