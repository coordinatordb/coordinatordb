-- ordered: false
SELECT count() AS pair_count, sum(e.value - m.prior_value) AS total_increase
FROM events AS e
INNER JOIN (
    SELECT user_id, value AS prior_value
    FROM events
    WHERE id <= 30000
) AS m ON e.user_id = m.user_id AND e.value > m.prior_value
