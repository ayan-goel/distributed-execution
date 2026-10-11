CREATE TABLE multipart_cleanup_tombstones (
    upload_id uuid PRIMARY KEY REFERENCES artifact_multipart_uploads(upload_id),
    backend_upload_id text CHECK (octet_length(backend_upload_id) BETWEEN 1 AND 1024 AND backend_upload_id COLLATE "C" ~ '^[!-~]+$'),
    retention_seconds bigint NOT NULL CHECK (retention_seconds BETWEEN 1 AND 315360000),
    inactive_at timestamptz NOT NULL CHECK (isfinite(inactive_at)),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at))
);

CREATE FUNCTION require_multipart_cleanup_eligibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_job uuid; owner_attempt uuid; owner_project uuid;
    attempt_state text; finished timestamptz; orphan_seconds bigint;
BEGIN
    SELECT u.job_id,u.attempt_id,u.project_id INTO owner_job,owner_attempt,owner_project
        FROM artifact_uploads u JOIN artifact_multipart_uploads m USING(upload_id)
        WHERE u.upload_id=NEW.upload_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'cleanup requires a multipart declaration' USING ERRCODE='23503';
    END IF;
    -- Match upload/publication lock order. Terminal attempt ownership cannot
    -- grant new capabilities, even when the job has a live replacement attempt.
    PERFORM 1 FROM jobs WHERE id=owner_job FOR UPDATE;
    SELECT state,finished_at INTO attempt_state,finished FROM attempts WHERE id=owner_attempt FOR UPDATE;
    SELECT orphan_retention_seconds INTO orphan_seconds FROM projects WHERE id=owner_project FOR SHARE;
    SELECT backend_upload_id INTO NEW.backend_upload_id FROM artifact_multipart_uploads
        WHERE upload_id=NEW.upload_id FOR UPDATE;
    IF attempt_state NOT IN ('SUCCEEDED','FAILED','LOST','CANCELLED') OR
       finished IS NULL OR NOT isfinite(finished) THEN
        RAISE EXCEPTION 'active work cannot authorize multipart cleanup' USING ERRCODE='23514';
    END IF;
    NEW.retention_seconds := orphan_seconds;
    NEW.inactive_at := finished;
    -- The two-minute floor covers existing short-lived grant delivery after
    -- terminal transition. In-flight backend writes still require retry/rescan.
    NEW.expires_at := finished + GREATEST(orphan_seconds,120) * interval '1 second';
    NEW.created_at := clock_timestamp();
    IF NEW.expires_at > NEW.created_at THEN
        RAISE EXCEPTION 'multipart retention has not expired' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_multipart_cleanup_eligibility BEFORE INSERT ON multipart_cleanup_tombstones
FOR EACH ROW EXECUTE FUNCTION require_multipart_cleanup_eligibility();

CREATE FUNCTION protect_multipart_cleanup_tombstone() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: an abort decision cannot lose or replace its immutable upload
    -- and policy evidence. Metadata expiry needs a separate verified lifecycle.
    RAISE EXCEPTION 'multipart cleanup identity is immutable' USING ERRCODE='23514';
END $$;
CREATE TRIGGER protect_multipart_cleanup_tombstone BEFORE UPDATE OR DELETE ON multipart_cleanup_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_multipart_cleanup_tombstone();

CREATE FUNCTION reject_binding_after_multipart_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- A lost initialization reply cannot later become a winning binding once
    -- the declaration is sealed for cleanup. Existing winners remain unchanged.
    IF OLD.backend_upload_id IS NULL AND NEW.backend_upload_id IS NOT NULL AND EXISTS (
        SELECT 1 FROM multipart_cleanup_tombstones WHERE upload_id=NEW.upload_id
    ) THEN
        RAISE EXCEPTION 'multipart cleanup prevents late binding' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reject_binding_after_multipart_cleanup BEFORE UPDATE OF backend_upload_id ON artifact_multipart_uploads
FOR EACH ROW EXECUTE FUNCTION reject_binding_after_multipart_cleanup();
