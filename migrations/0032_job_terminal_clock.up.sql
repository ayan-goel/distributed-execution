ALTER TABLE jobs ADD COLUMN terminal_at timestamptz;

-- Legacy rows do not prove when a queued cancellation or direct terminal write
-- happened. Restart their retention at upgrade, preserving any later evidence.
-- Run the existing deferred job checks during backfill so pending row events
-- cannot block the subsequent constraint/index/trigger DDL in this transaction.
SET CONSTRAINTS job_ownership,accepted_manifest_identity IMMEDIATE;
UPDATE jobs j SET terminal_at=GREATEST(clock_timestamp(),
    CASE WHEN isfinite(j.created_at) THEN j.created_at END,
    (SELECT max(e.created_at) FROM job_events e WHERE e.job_id=j.id AND isfinite(e.created_at)),
    (SELECT max(a.finished_at) FROM attempts a WHERE a.job_id=j.id AND isfinite(a.finished_at)))
WHERE j.state IN ('SUCCEEDED','FAILED','CANCELLED');
SET CONSTRAINTS job_ownership,accepted_manifest_identity DEFERRED;

ALTER TABLE jobs ADD CONSTRAINT jobs_terminal_clock CHECK (
    (state IN ('SUCCEEDED','FAILED','CANCELLED')) = (terminal_at IS NOT NULL)
    AND (terminal_at IS NULL OR isfinite(terminal_at))
);
CREATE INDEX terminal_job_retention ON jobs(project_id,terminal_at,id) WHERE terminal_at IS NOT NULL;

CREATE FUNCTION protect_job_terminal_clock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.terminal_at IS NOT NULL THEN
        -- INVARIANT: replay and unrelated maintenance cannot move the clock
        -- that determines when terminal job metadata becomes eligible to expire.
        IF NEW.terminal_at IS DISTINCT FROM OLD.terminal_at THEN
            RAISE EXCEPTION 'terminal job clock is immutable' USING ERRCODE='23514';
        END IF;
    ELSIF NEW.state IN ('SUCCEEDED','FAILED','CANCELLED') THEN
        -- Database time after row locking covers every terminal path, including
        -- cancellation without an attempt. Caller-supplied timestamps confer no authority.
        NEW.terminal_at := clock_timestamp();
    ELSIF NEW.terminal_at IS NOT NULL THEN
        RAISE EXCEPTION 'live jobs cannot have terminal clocks' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_job_terminal_clock BEFORE INSERT OR UPDATE ON jobs
FOR EACH ROW EXECUTE FUNCTION protect_job_terminal_clock();
