CREATE TABLE orphan_cleanup_scans (
    upload_id uuid PRIMARY KEY REFERENCES orphan_upload_tombstones(upload_id),
    key_marker text NOT NULL DEFAULT '' CHECK (octet_length(key_marker)<=1024),
    version_id_marker text NOT NULL DEFAULT '' CHECK (octet_length(version_id_marker)<=1024),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision>=0),
    next_scan_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(next_scan_at)),
    CHECK (key_marker<>'' OR version_id_marker='')
);
ALTER TABLE orphan_version_tombstones ADD COLUMN last_attempt_at timestamptz CHECK (isfinite(last_attempt_at));
CREATE INDEX orphan_cleanup_retry ON orphan_version_tombstones(upload_id,last_attempt_at,object_version) WHERE deleted_at IS NULL;

CREATE FUNCTION protect_orphan_cleanup_scan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: a scan cannot forget or replace the sealed key's identity.
    -- Compare-and-swap revisions prevent older pages from rewinding discovery.
    IF TG_OP='DELETE' OR NEW.upload_id<>OLD.upload_id OR NEW.revision<OLD.revision THEN
        RAISE EXCEPTION 'orphan scan identity or revision cannot regress' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_orphan_cleanup_scan BEFORE UPDATE OR DELETE ON orphan_cleanup_scans
FOR EACH ROW EXECUTE FUNCTION protect_orphan_cleanup_scan();
