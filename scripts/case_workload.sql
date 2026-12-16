-- Read-only queue snapshot. No account identifiers or analyst names.
SELECT status, count(*) AS cases,
       count(*) FILTER (WHERE assignee IS NULL) AS unassigned,
       count(*) FILTER (WHERE sla_paused_at IS NULL AND sla_due_at < now()) AS overdue,
       count(*) FILTER (WHERE sla_paused_at IS NOT NULL) AS paused,
       max(now() - opened_at) AS oldest_age
FROM cases
WHERE status <> 'RESOLVED'
GROUP BY status ORDER BY status;

SELECT date_trunc('day', resolved_at AT TIME ZONE 'UTC') AS resolved_day_utc,
       count(*) AS resolved,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY resolved_at - opened_at) AS median_elapsed,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY resolved_at - opened_at) AS p95_elapsed
FROM cases
WHERE status = 'RESOLVED' AND resolved_at >= now() - interval '30 days'
GROUP BY 1 ORDER BY 1;
