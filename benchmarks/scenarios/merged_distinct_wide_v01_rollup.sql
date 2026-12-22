-- ordered: false
SELECT uniqExactMerge(v01_state) AS distinct_v01
FROM (
    SELECT id % 16 AS shard, uniqExactState(v01) AS v01_state
    FROM wide_events
    GROUP BY shard
) AS shard_states
