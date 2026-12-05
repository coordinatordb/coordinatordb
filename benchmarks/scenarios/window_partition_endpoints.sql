-- ordered: false
SELECT count() AS row_count, sum(abs(last_amount - first_amount)) AS endpoint_change
FROM (
    SELECT first_value(value) OVER user_timeline AS first_amount,
           last_value(value) OVER user_timeline AS last_amount
    FROM events
    WINDOW user_timeline AS (
        PARTITION BY user_id ORDER BY ts, id
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
) AS event_endpoints
