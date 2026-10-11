-- Downgrade must not forget pending deletion or serve an expired artifact as live.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM artifact_tombstones) OR EXISTS (
        SELECT 1 FROM projects WHERE
        (job_retention_seconds,success_retention_seconds,failure_retention_seconds,orphan_retention_seconds)
            IS DISTINCT FROM (7776000::bigint,2592000::bigint,604800::bigint,86400::bigint)
    ) THEN
        RAISE EXCEPTION 'retention state prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TABLE artifact_tombstones;
DROP FUNCTION protect_artifact_tombstone();
DROP FUNCTION require_artifact_retention_eligibility();
DROP INDEX terminal_artifact_retention;
ALTER TABLE projects DROP COLUMN job_retention_seconds, DROP COLUMN success_retention_seconds,
    DROP COLUMN failure_retention_seconds, DROP COLUMN orphan_retention_seconds;
