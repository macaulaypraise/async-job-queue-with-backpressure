-- Table: v1_jobs (renamed by the v2_schema migration). At the v1.0.0 tag it is jobs.
-- Job wait per client for a v1 run.
--
-- v1 has no started_at column. heartbeat_at stands in for it: mark_running()
-- sets it when the worker claims the job, and the heartbeat loop sleeps 5 s
-- before its first write. The bench job (send_email) takes 0.1 s, so
-- heartbeat_at is the start time. Do not reuse this query for jobs over 5 s.

WITH w AS (
    SELECT payload->>'client'                      AS client,
           extract(epoch FROM heartbeat_at - created_at) AS wait_s
    FROM v1_jobs
    WHERE status = 'completed'
      AND payload->>'client' IS NOT NULL            -- payload is json, not jsonb
),
groups AS (
    SELECT client AS grp, wait_s FROM w
    UNION ALL
    -- Quiet clients pooled: per-client samples are too small for a p99.
    SELECT 'quiet (B-H pooled)', wait_s FROM w WHERE client <> 'A'
)
SELECT grp                                                                     AS client,
       count(*)                                                                AS jobs,
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY wait_s)::numeric, 2) AS p50_wait_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY wait_s)::numeric, 2) AS p95_wait_s,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY wait_s)::numeric, 2) AS p99_wait_s,
       round(max(wait_s)::numeric, 2)                                          AS max_wait_s
FROM groups
GROUP BY grp
ORDER BY grp;

-- Drain rate over the run: completed jobs / (last completion - first submit).
SELECT
    count(*)                                                          AS completed,
    round((count(*) / extract(epoch FROM max(updated_at) - min(created_at)))::numeric, 2)
                                                                      AS drain_jobs_per_s
FROM v1_jobs
WHERE status = 'completed';
