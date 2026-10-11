CREATE TABLE orphan_upload_tombstones (
    upload_id uuid PRIMARY KEY REFERENCES artifact_uploads(upload_id),
    protected_version text CHECK (octet_length(protected_version) BETWEEN 1 AND 1024 AND protected_version<>'null' AND protected_version COLLATE "C" ~ '^[!-~]+$'),
    retention_seconds bigint NOT NULL CHECK (retention_seconds BETWEEN 1 AND 315360000),
    inactive_at timestamptz NOT NULL CHECK (isfinite(inactive_at)),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at))
);

CREATE FUNCTION require_orphan_upload_eligibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_job uuid; owner_attempt uuid; owner_project uuid;
    attempt_state text; finished timestamptz; orphan_seconds bigint;
BEGIN
    SELECT job_id,attempt_id,project_id INTO owner_job,owner_attempt,owner_project
        FROM artifact_uploads WHERE upload_id=NEW.upload_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'orphan cleanup requires an artifact upload' USING ERRCODE='23503';
    END IF;
    -- Match publication lock order. An old terminal attempt can be sealed while
    -- its job retries, since each replacement has a separate immutable key.
    PERFORM 1 FROM jobs WHERE id=owner_job FOR UPDATE;
    SELECT state,finished_at INTO attempt_state,finished FROM attempts WHERE id=owner_attempt FOR UPDATE;
    SELECT orphan_retention_seconds INTO orphan_seconds FROM projects WHERE id=owner_project FOR SHARE;
    PERFORM 1 FROM artifact_uploads WHERE upload_id=NEW.upload_id FOR UPDATE;
    IF attempt_state NOT IN ('SUCCEEDED','FAILED','LOST','CANCELLED') OR
       finished IS NULL OR NOT isfinite(finished) THEN
        RAISE EXCEPTION 'active work cannot authorize orphan cleanup' USING ERRCODE='23514';
    END IF;
    SELECT object_version INTO NEW.protected_version FROM artifacts WHERE upload_id=NEW.upload_id;
    NEW.retention_seconds := orphan_seconds;
    NEW.inactive_at := finished;
    -- Cover short-lived grant delivery even under a shorter orphan policy.
    -- In-flight storage writes still require subsequent discovery and rescan.
    NEW.expires_at := finished + GREATEST(orphan_seconds,120) * interval '1 second';
    NEW.created_at := clock_timestamp();
    IF NEW.expires_at > NEW.created_at THEN
        RAISE EXCEPTION 'orphan retention has not expired' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_orphan_upload_eligibility BEFORE INSERT ON orphan_upload_tombstones
FOR EACH ROW EXECUTE FUNCTION require_orphan_upload_eligibility();

CREATE FUNCTION protect_orphan_upload_tombstone() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: the verified version remains excluded even if its normal
    -- artifact retention later removes metadata. It never becomes orphan data.
    RAISE EXCEPTION 'orphan upload cleanup identity is immutable' USING ERRCODE='23514';
END $$;
CREATE TRIGGER protect_orphan_upload_tombstone BEFORE UPDATE OR DELETE ON orphan_upload_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_orphan_upload_tombstone();

CREATE FUNCTION reject_publication_after_orphan_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_job uuid; owner_attempt uuid;
BEGIN
    SELECT job_id,attempt_id INTO owner_job,owner_attempt FROM artifact_uploads WHERE upload_id=NEW.upload_id;
    PERFORM 1 FROM jobs WHERE id=owner_job FOR UPDATE;
    PERFORM 1 FROM attempts WHERE id=owner_attempt FOR UPDATE;
    PERFORM 1 FROM artifact_uploads WHERE upload_id=NEW.upload_id FOR UPDATE;
    -- Serialize publication with sealing, including direct database writers.
    -- Late verification must not resurrect bytes already eligible for deletion.
    IF EXISTS (SELECT 1 FROM orphan_upload_tombstones WHERE upload_id=NEW.upload_id) THEN
        RAISE EXCEPTION 'orphan cleanup prevents late artifact publication' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reject_publication_after_orphan_cleanup BEFORE INSERT ON artifacts
FOR EACH ROW EXECUTE FUNCTION reject_publication_after_orphan_cleanup();

CREATE TABLE orphan_version_tombstones (
    upload_id uuid NOT NULL REFERENCES orphan_upload_tombstones(upload_id),
    object_version text NOT NULL CHECK (octet_length(object_version) BETWEEN 1 AND 1024 AND object_version<>'null' AND object_version COLLATE "C" ~ '^[!-~]+$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    deleted_at timestamptz CHECK (isfinite(deleted_at) AND deleted_at>=created_at),
    PRIMARY KEY(upload_id,object_version)
);
CREATE INDEX pending_orphan_deletions ON orphan_version_tombstones(upload_id,object_version) WHERE deleted_at IS NULL;

CREATE FUNCTION require_orphan_version_eligibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE protected text;
BEGIN
    SELECT protected_version INTO protected FROM orphan_upload_tombstones WHERE upload_id=NEW.upload_id FOR SHARE;
    IF NOT FOUND OR protected=NEW.object_version OR NEW.deleted_at IS NOT NULL THEN
        RAISE EXCEPTION 'version is not eligible for orphan cleanup' USING ERRCODE='23514';
    END IF;
    -- The declaration FK binds the exact generated key; dataset namespaces
    -- cannot enter this catalog, and verified artifact bytes remain protected.
    NEW.created_at := clock_timestamp();
    RETURN NEW;
END $$;
CREATE TRIGGER require_orphan_version_eligibility BEFORE INSERT ON orphan_version_tombstones
FOR EACH ROW EXECUTE FUNCTION require_orphan_version_eligibility();

CREATE FUNCTION protect_orphan_version_tombstone() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Preserve pending exact-version authority across uncertain storage outcomes.
    -- A confirmed deletion may be acknowledged once without changing its target.
    IF TG_OP='DELETE' OR ROW(NEW.upload_id,NEW.object_version,NEW.created_at)
       IS DISTINCT FROM ROW(OLD.upload_id,OLD.object_version,OLD.created_at) OR
       OLD.deleted_at IS NOT NULL AND OLD.deleted_at IS DISTINCT FROM NEW.deleted_at THEN
        RAISE EXCEPTION 'orphan version cleanup identity is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_orphan_version_tombstone BEFORE UPDATE OR DELETE ON orphan_version_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_orphan_version_tombstone();
