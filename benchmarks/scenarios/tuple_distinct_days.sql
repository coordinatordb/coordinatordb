-- ordered: false
SELECT uniqExact(tuple(user_id, toDate(ts))) AS active_user_days
FROM events
