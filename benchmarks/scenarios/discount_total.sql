-- ordered: false
SELECT count() AS event_count, coalesce(toFloat64(sum(discounted_price)), 0.0) AS total_price
FROM (
    SELECT toDecimal64(toUInt32(value), 0) * toDecimal64('0.85', 2) AS discounted_price
    FROM events
) AS prices
WHERE discounted_price >= toDecimal64('375.25', 2)
