-- ordered: false
SELECT sum(sqrt(value)) AS root_sum, sum(log2(value + 1)) AS log_sum
FROM events
