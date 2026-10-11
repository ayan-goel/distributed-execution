CREATE TABLE dataset_orphan_upload_tombstones (
    upload_id uuid PRIMARY KEY REFERENCES dataset_uploads(id),
    protected_version text CHECK (octet_length(protected_version) BETWEEN 1 AND 1024 AND protected_version<>'null' AND protected_version COLLATE "C" ~ '^[!-~]+$'),
    retention_seconds bigint NOT NULL CHECK (retention_seconds BETWEEN 1 AND 315360000),
    inactive_at timestamptz NOT NULL CHECK (isfinite(inactive_at)),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    created_at timestamptz NOT NULL CHECK (isfinite(created_at)),
    cleanup_after timestamptz NOT NULL CHECK (isfinite(cleanup_after) AND cleanup_after>=created_at+interval '2 minutes')
);

CREATE FUNCTION require_dataset_orphan_eligibility() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_project uuid; declared timestamptz; orphan_seconds bigint;
BEGIN
    -- Fresh snapshots after ownership waits are required to freeze any
    -- registration that committed before this seal, including direct writers.
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'dataset dependencies require read committed' USING ERRCODE='25001';
    END IF;
    SELECT project_id INTO owner_project FROM dataset_uploads WHERE id=NEW.upload_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'dataset cleanup requires a declaration' USING ERRCODE='23503';
    END IF;
    -- Match registration's project -> upload order. Policy changes serialize
    -- here without holding database ownership during storage verification.
    SELECT orphan_retention_seconds INTO orphan_seconds FROM projects WHERE id=owner_project FOR SHARE;
    SELECT created_at INTO declared FROM dataset_uploads WHERE id=NEW.upload_id FOR UPDATE;
    IF declared IS NULL OR NOT isfinite(declared) THEN
        RAISE EXCEPTION 'dataset declaration clock is invalid' USING ERRCODE='23514';
    END IF;
    SELECT object_version INTO NEW.protected_version FROM datasets WHERE upload_id=NEW.upload_id;
    NEW.retention_seconds := orphan_seconds;
    NEW.inactive_at := declared;
    NEW.expires_at := declared+GREATEST(orphan_seconds,120)*interval '1 second';
    NEW.created_at := clock_timestamp();
    IF NEW.expires_at>NEW.created_at THEN
        RAISE EXCEPTION 'dataset upload retention has not expired' USING ERRCODE='23514';
    END IF;
    -- Old declarations can receive replayed grants until this seal. Wait a
    -- full delivery grace after sealing before any discovered version is deleted.
    NEW.cleanup_after := NEW.created_at+interval '2 minutes';
    RETURN NEW;
END $$;
CREATE TRIGGER require_dataset_orphan_eligibility BEFORE INSERT ON dataset_orphan_upload_tombstones
FOR EACH ROW EXECUTE FUNCTION require_dataset_orphan_eligibility();

-- INVARIANT: the registered version exclusion survives metadata cleanup and
-- cannot be weakened by a later policy change or an uncertain storage reply.
CREATE TRIGGER protect_dataset_orphan_tombstone BEFORE UPDATE OR DELETE ON dataset_orphan_upload_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_orphan_upload_tombstone();

CREATE FUNCTION reject_dataset_registration_after_orphan_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- A repeatable-read snapshot can hide a committed seal after a lock wait.
    -- Fail closed before it can bind deletion-authorized bytes as a dataset.
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'dataset dependencies require read committed' USING ERRCODE='25001';
    END IF;
    PERFORM 1 FROM projects WHERE id=NEW.project_id FOR SHARE;
    PERFORM 1 FROM dataset_uploads WHERE id=NEW.upload_id AND project_id=NEW.project_id FOR UPDATE;
    IF EXISTS(SELECT 1 FROM dataset_orphan_upload_tombstones WHERE upload_id=NEW.upload_id) THEN
        RAISE EXCEPTION 'dataset upload expired' USING ERRCODE='23514',CONSTRAINT='dataset_upload_open';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reject_dataset_registration_after_orphan_cleanup BEFORE INSERT ON datasets
FOR EACH ROW EXECUTE FUNCTION reject_dataset_registration_after_orphan_cleanup();
