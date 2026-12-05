-- ordered: false
SELECT toFloat64(sum(toDecimal64(id % 10000, 0) * toDecimal64('0.01', 2))) AS total_amount
FROM events
