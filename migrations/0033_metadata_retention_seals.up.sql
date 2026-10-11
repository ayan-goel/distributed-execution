-- Keep compact identity/cleanup authority after payload reclamation. A sweep
-- owns one decision so its children cannot expire independently during a run.
CREATE TABLE metadata_retention_tombstones (
    scope_id uuid NOT NULL,
    scope_kind text NOT NULL CHECK (scope_kind IN ('JOB','SWEEP')),
    project_id uuid NOT NULL REFERENCES projects(id),
    job_id uuid UNIQUE,
    sweep_id uuid UNIQUE,
    retention_seconds bigint NOT NULL CHECK (retention_seconds BETWEEN 86400 AND 315360000),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    created_at timestamptz NOT NULL CHECK (isfinite(created_at) AND created_at >= expires_at),
    PRIMARY KEY(scope_kind,scope_id),
    FOREIGN KEY(job_id,project_id) REFERENCES jobs(id,project_id),
    FOREIGN KEY(project_id,sweep_id) REFERENCES sweeps(project_id,id),
    CHECK ((job_id IS NULL) <> (sweep_id IS NULL)),
    CHECK (scope_id=coalesce(job_id,sweep_id))
);

CREATE FUNCTION require_metadata_retention_eligibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_project uuid; child_sweep uuid; expected integer; actual integer;
    terminal_count integer; finished timestamptz;
BEGIN
    -- Locks do not refresh a repeatable-read snapshot. Eligibility must see
    -- policy, membership, and cleanup acknowledgements committed while waiting.
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'metadata dependencies require read committed' USING ERRCODE='25001';
    END IF;
    -- Serialize with retry, cancellation, and policy transitions. Row locks also
    -- fence direct writers that do not use the control-plane transition lock.
    PERFORM pg_advisory_xact_lock(1146310734);
    IF (NEW.job_id IS NULL) = (NEW.sweep_id IS NULL) THEN
        RAISE EXCEPTION 'metadata expiry requires one scope' USING ERRCODE='23514';
    END IF;
    IF NEW.job_id IS NOT NULL THEN
        SELECT project_id,sweep_id,terminal_at INTO owner_project,child_sweep,finished
            FROM jobs WHERE id=NEW.job_id FOR UPDATE;
        IF NOT FOUND OR child_sweep IS NOT NULL OR finished IS NULL THEN
            RAISE EXCEPTION 'metadata expiry requires a terminal standalone job' USING ERRCODE='23514';
        END IF;
    ELSE
        SELECT project_id,child_count INTO owner_project,expected
            FROM sweeps WHERE id=NEW.sweep_id FOR UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'metadata expiry requires an admitted sweep' USING ERRCODE='23503';
        END IF;
        PERFORM id FROM jobs WHERE sweep_id=NEW.sweep_id ORDER BY id FOR UPDATE;
        SELECT count(*),count(terminal_at),max(terminal_at) INTO actual,terminal_count,finished
            FROM jobs WHERE sweep_id=NEW.sweep_id;
        IF actual<>expected OR terminal_count<>expected THEN
            RAISE EXCEPTION 'metadata expiry requires every terminal sweep child' USING ERRCODE='23514';
        END IF;
    END IF;
    IF owner_project IS DISTINCT FROM NEW.project_id THEN
        RAISE EXCEPTION 'metadata expiry project mismatch' USING ERRCODE='23514';
    END IF;
    -- A short operator policy cannot consume the documented 24-hour retry
    -- horizon. Freeze the effective policy after lifecycle and project locks.
    SELECT greatest(job_retention_seconds,86400) INTO NEW.retention_seconds
        FROM projects WHERE id=owner_project FOR SHARE;
    NEW.scope_id := coalesce(NEW.job_id,NEW.sweep_id);
    -- Jobs and sweeps have separate UUID namespaces. Kind must participate in
    -- every lookup/fence so a valid cross-table collision cannot seal its neighbor.
    NEW.scope_kind := CASE WHEN NEW.job_id IS NULL THEN 'SWEEP' ELSE 'JOB' END;
    NEW.expires_at := finished + NEW.retention_seconds * interval '1 second';
    NEW.created_at := clock_timestamp();
    IF NEW.expires_at > NEW.created_at THEN
        RAISE EXCEPTION 'job metadata retention has not expired' USING ERRCODE='23514';
    END IF;
    -- Artifact periods can exceed the job period. Defer metadata reclamation
    -- until exact-version deletion is acknowledged; pending targets stay durable.
    IF EXISTS (
        SELECT 1 FROM jobs j JOIN artifact_uploads u ON u.job_id=j.id
        JOIN artifacts a ON a.upload_id=u.upload_id
        LEFT JOIN artifact_tombstones t ON t.artifact_id=a.id
        WHERE (j.id=NEW.job_id OR j.sweep_id=NEW.sweep_id) AND t.deleted_at IS NULL
    ) THEN
        RAISE EXCEPTION 'metadata expiry requires completed artifact retention' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_metadata_retention_eligibility BEFORE INSERT ON metadata_retention_tombstones
FOR EACH ROW EXECUTE FUNCTION require_metadata_retention_eligibility();

CREATE FUNCTION protect_metadata_retention_tombstone() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: retries must never regain access to a sealed source, even
    -- after policy changes or a maintenance restart.
    RAISE EXCEPTION 'metadata expiry authority is immutable' USING ERRCODE='23514';
END $$;
CREATE TRIGGER protect_metadata_retention_tombstone BEFORE UPDATE OR DELETE ON metadata_retention_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_metadata_retention_tombstone();

CREATE FUNCTION reject_expired_metadata_parent() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE parent_scope uuid; parent_kind text;
BEGIN
    IF TG_TABLE_NAME='sweeps' THEN
        IF NEW.parent_sweep_id IS NULL THEN RETURN NEW; END IF;
    ELSE
        IF NEW.parent_job_id IS NULL AND NEW.sweep_id IS NULL THEN RETURN NEW; END IF;
    END IF;
    -- An older snapshot can miss a seal even after its parent lock releases.
    -- Reject that isolation mode instead of admitting work from expired payloads.
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'metadata dependencies require read committed' USING ERRCODE='25001';
    END IF;
    IF TG_TABLE_NAME='sweeps' THEN
        IF NEW.parent_sweep_id IS NOT NULL THEN
            PERFORM id FROM sweeps WHERE id=NEW.parent_sweep_id FOR SHARE;
            parent_scope := NEW.parent_sweep_id;
            parent_kind := 'SWEEP';
        END IF;
    ELSE
        IF NEW.parent_job_id IS NOT NULL THEN
            SELECT coalesce(sweep_id,id),CASE WHEN sweep_id IS NULL THEN 'JOB' ELSE 'SWEEP' END
                INTO parent_scope,parent_kind FROM jobs
                WHERE id=NEW.parent_job_id FOR SHARE;
        END IF;
        IF NEW.sweep_id IS NOT NULL THEN
            -- Lock membership against scope sealing, including direct inserts
            -- that try to append another child after a sweep has expired.
            PERFORM id FROM sweeps WHERE id=NEW.sweep_id FOR SHARE;
            IF EXISTS(SELECT 1 FROM metadata_retention_tombstones WHERE sweep_id=NEW.sweep_id) THEN
                RAISE EXCEPTION 'expired sweep cannot admit children' USING ERRCODE='23514';
            END IF;
        END IF;
    END IF;
    IF EXISTS(SELECT 1 FROM metadata_retention_tombstones WHERE scope_kind=parent_kind AND scope_id=parent_scope) THEN
        RAISE EXCEPTION 'expired metadata cannot admit retries' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reject_expired_job_parent BEFORE INSERT ON jobs
FOR EACH ROW EXECUTE FUNCTION reject_expired_metadata_parent();
CREATE TRIGGER reject_expired_sweep_parent BEFORE INSERT ON sweeps
FOR EACH ROW EXECUTE FUNCTION reject_expired_metadata_parent();
