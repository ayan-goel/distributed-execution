package store

type LogSnapshot struct {
	GapRecords map[string]float64 `json:"gapRecords"`
	Finished   map[string]int64   `json:"finished"`
}

// Completion validation requires its summary to cover every registered gap.
// Replace segment evidence with that summary to include dropped tails once.
// Exclude sealed metadata before compaction can erase only part of its evidence.
const logSnapshotColumn = `,
	(WITH log_attempts AS MATERIALIZED (
		SELECT a.id,a.finished_at,convert_from(c.manifest_json,'UTF8')::jsonb summary
		FROM attempts a JOIN jobs j ON j.id=a.job_id
		LEFT JOIN attempt_completions c ON c.attempt_id=a.id
		WHERE NOT (` + metadataExpiredJobSQL + `)
	), gaps AS (
		SELECT lower(s.stream) stream,
			(g->>'lastSequence')::numeric-(g->>'firstSequence')::numeric+1 n
		FROM log_segments s JOIN log_attempts a ON a.id=s.attempt_id
		CROSS JOIN LATERAL jsonb_array_elements(s.gaps) g
		WHERE jsonb_typeof(a.summary->'gaps') IS DISTINCT FROM 'array'
		UNION ALL
		SELECT g->>'stream', (g->>'last')::numeric-(g->>'first')::numeric+1
		FROM log_attempts a CROSS JOIN LATERAL jsonb_array_elements(
			CASE WHEN jsonb_typeof(a.summary->'gaps')='array'
			THEN a.summary->'gaps' ELSE '[]'::jsonb END) g
	), gap_counts AS (
		-- Numeric accumulation avoids bigint overflow across retained attempts.
		-- Convert only the final totals to Prometheus-compatible floating point.
		SELECT stream,sum(n)::double precision n FROM gaps GROUP BY stream
	), finished AS (
		SELECT CASE summary->'logsComplete' WHEN 'true'::jsonb THEN 'complete'
			WHEN 'false'::jsonb THEN 'incomplete' ELSE 'unreported' END status,count(*) n
		FROM log_attempts WHERE finished_at IS NOT NULL GROUP BY status
	)
	SELECT jsonb_build_object(
		'gapRecords',coalesce((SELECT jsonb_object_agg(stream,n) FROM gap_counts),'{}'::jsonb),
		'finished',coalesce((SELECT jsonb_object_agg(status,n) FROM finished),'{}'::jsonb)))`
