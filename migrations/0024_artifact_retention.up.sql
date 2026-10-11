ALTER TABLE projects
    ADD COLUMN job_retention_seconds bigint NOT NULL DEFAULT 7776000 CHECK (job_retention_seconds BETWEEN 1 AND 315360000),
    ADD COLUMN success_retention_seconds bigint NOT NULL DEFAULT 2592000 CHECK (success_retention_seconds BETWEEN 1 AND 315360000),
    ADD COLUMN failure_retention_seconds bigint NOT NULL DEFAULT 604800 CHECK (failure_retention_seconds BETWEEN 1 AND 315360000),
    ADD COLUMN orphan_retention_seconds bigint NOT NULL DEFAULT 86400 CHECK (orphan_retention_seconds BETWEEN 1 AND 315360000);

-- The immutable artifact/declaration joins bind the exact key and version.
-- Pending tombstones retain that identity across storage failures and restarts.
CREATE TABLE artifact_tombstones (
    artifact_id uuid PRIMARY KEY REFERENCES artifacts(id),
    retention_seconds bigint NOT NULL CHECK (retention_seconds BETWEEN 1 AND 315360000),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    deleted_at timestamptz CHECK (isfinite(deleted_at) AND deleted_at >= created_at)
);
CREATE INDEX pending_artifact_deletions ON artifact_tombstones(created_at,artifact_id) WHERE deleted_at IS NULL;
CREATE INDEX terminal_artifact_retention ON attempts(job_id,finished_at,id)
WHERE state IN ('SUCCEEDED','FAILED','LOST','CANCELLED');

CREATE FUNCTION require_artifact_retention_eligibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_job uuid; owner_attempt uuid; owner_project uuid; job_state text;
    attempt_state text; finished timestamptz; success_seconds bigint; failure_seconds bigint;
BEGIN
    SELECT u.job_id,u.attempt_id,u.project_id INTO owner_job,owner_attempt,owner_project
        FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id WHERE a.id=NEW.artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'cleanup requires a verified artifact' USING ERRCODE='23503';
    END IF;
    -- Match lifecycle lock order. A terminal job cannot acquire replacement
    -- work, and the locked attempt cannot accept a concurrent completion.
    SELECT state INTO job_state FROM jobs WHERE id=owner_job FOR UPDATE;
    SELECT state,finished_at INTO attempt_state,finished FROM attempts WHERE id=owner_attempt FOR UPDATE;
    SELECT success_retention_seconds,failure_retention_seconds INTO success_seconds,failure_seconds
        FROM projects WHERE id=owner_project FOR SHARE;
    IF job_state NOT IN ('SUCCEEDED','FAILED','CANCELLED') OR
       attempt_state NOT IN ('SUCCEEDED','FAILED','LOST','CANCELLED') OR
       finished IS NULL OR NOT isfinite(finished) THEN
        RAISE EXCEPTION 'active work cannot be tombstoned' USING ERRCODE='23514';
    END IF;
    NEW.retention_seconds := CASE WHEN attempt_state='SUCCEEDED' THEN success_seconds ELSE failure_seconds END;
    NEW.expires_at := finished + NEW.retention_seconds * interval '1 second';
    NEW.created_at := clock_timestamp();
    IF NEW.expires_at > NEW.created_at OR NEW.deleted_at IS NOT NULL THEN
        RAISE EXCEPTION 'artifact retention has not expired' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_artifact_retention_eligibility BEFORE INSERT ON artifact_tombstones
FOR EACH ROW EXECUTE FUNCTION require_artifact_retention_eligibility();

CREATE FUNCTION protect_artifact_tombstone() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: a pending cleanup identity cannot disappear or be rebound.
    -- Completed cleanup history may later be removed with expired job metadata.
    IF TG_OP='DELETE' THEN
        IF OLD.deleted_at IS NULL THEN
            RAISE EXCEPTION 'pending artifact cleanup cannot be forgotten' USING ERRCODE='23514';
        END IF;
        RETURN OLD;
    END IF;
    IF (OLD.artifact_id,OLD.retention_seconds,OLD.expires_at,OLD.created_at)
        IS DISTINCT FROM (NEW.artifact_id,NEW.retention_seconds,NEW.expires_at,NEW.created_at) OR
        OLD.deleted_at IS NOT NULL AND OLD.deleted_at IS DISTINCT FROM NEW.deleted_at THEN
        RAISE EXCEPTION 'artifact cleanup identity is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_artifact_tombstone BEFORE UPDATE OR DELETE ON artifact_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_artifact_tombstone();
