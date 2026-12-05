-- ordered: false
SELECT count(parsed_id) AS valid_count, coalesce(sum(parsed_id), 0) AS id_sum
FROM (
    SELECT toUInt64OrNull(if(id % 10 = 0, event_type, toString(user_id))) AS parsed_id
    FROM events
) AS parsed_events
