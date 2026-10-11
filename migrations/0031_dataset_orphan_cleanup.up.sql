CREATE TABLE dataset_orphan_cleanup_scans (
    upload_id uuid PRIMARY KEY REFERENCES dataset_orphan_upload_tombstones(upload_id),
    key_marker text NOT NULL DEFAULT '' CHECK (octet_length(key_marker)<=1024),
    version_id_marker text NOT NULL DEFAULT '' CHECK (octet_length(version_id_marker)<=1024),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision>=0),
    next_scan_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(next_scan_at)),
    CHECK (key_marker<>'' OR version_id_marker='')
);
CREATE TRIGGER protect_dataset_orphan_scan BEFORE UPDATE OR DELETE ON dataset_orphan_cleanup_scans
FOR EACH ROW EXECUTE FUNCTION protect_orphan_cleanup_scan();

CREATE TABLE dataset_orphan_version_tombstones (
    upload_id uuid NOT NULL REFERENCES dataset_orphan_upload_tombstones(upload_id),
    object_version text NOT NULL CHECK (octet_length(object_version) BETWEEN 1 AND 1024 AND object_version<>'null' AND object_version COLLATE "C" ~ '^[!-~]+$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    deleted_at timestamptz CHECK (isfinite(deleted_at) AND deleted_at>=created_at),
    last_attempt_at timestamptz CHECK (isfinite(last_attempt_at)),
    PRIMARY KEY(upload_id,object_version)
);
CREATE INDEX pending_dataset_orphan_deletions ON dataset_orphan_version_tombstones(upload_id,last_attempt_at,object_version) WHERE deleted_at IS NULL;

CREATE FUNCTION require_dataset_orphan_version() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE protected text; available timestamptz;
BEGIN
    SELECT protected_version,cleanup_after INTO protected,available
        FROM dataset_orphan_upload_tombstones WHERE upload_id=NEW.upload_id FOR SHARE;
    -- INVARIANT: the registered version never becomes orphan data. A sealed
    -- declaration and elapsed post-seal grace are required before authorizing I/O.
    IF NOT FOUND OR protected=NEW.object_version OR available>clock_timestamp()
       OR NEW.deleted_at IS NOT NULL OR NEW.last_attempt_at IS NOT NULL THEN
        RAISE EXCEPTION 'dataset version is not eligible for cleanup' USING ERRCODE='23514';
    END IF;
    NEW.created_at := clock_timestamp();
    RETURN NEW;
END $$;
CREATE TRIGGER require_dataset_orphan_version BEFORE INSERT ON dataset_orphan_version_tombstones
FOR EACH ROW EXECUTE FUNCTION require_dataset_orphan_version();
CREATE TRIGGER protect_dataset_orphan_version BEFORE UPDATE OR DELETE ON dataset_orphan_version_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_orphan_version_tombstone();
