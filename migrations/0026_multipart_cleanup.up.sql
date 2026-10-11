CREATE TABLE multipart_cleanup_scans (
    upload_id uuid PRIMARY KEY REFERENCES multipart_cleanup_tombstones(upload_id),
    key_marker text NOT NULL DEFAULT '' CHECK (octet_length(key_marker) <= 1024),
    upload_id_marker text NOT NULL DEFAULT '' CHECK (octet_length(upload_id_marker) <= 1024),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    next_scan_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(next_scan_at)),
    CHECK (key_marker = '' OR upload_id_marker <> '')
);
CREATE TABLE multipart_cleanup_aborts (
    upload_id uuid NOT NULL REFERENCES multipart_cleanup_tombstones(upload_id),
    backend_upload_id text NOT NULL CHECK (octet_length(backend_upload_id) BETWEEN 1 AND 1024 AND backend_upload_id COLLATE "C" ~ '^[!-~]+$'),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    last_attempt_at timestamptz CHECK (isfinite(last_attempt_at)),
    confirmed_at timestamptz CHECK (isfinite(confirmed_at)),
    PRIMARY KEY (upload_id,backend_upload_id)
);
CREATE INDEX multipart_cleanup_pending ON multipart_cleanup_aborts(upload_id,last_attempt_at)
    WHERE confirmed_at IS NULL;

CREATE FUNCTION protect_multipart_cleanup_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: progress cannot discard the inactive declaration or retarget a
    -- pending abort. Repeated discovery may reopen confirmation for late writes.
    IF TG_OP='DELETE' OR NEW.upload_id<>OLD.upload_id THEN
        RAISE EXCEPTION 'multipart cleanup progress identity is immutable' USING ERRCODE='23514';
    END IF;
    IF TG_TABLE_NAME='multipart_cleanup_aborts' THEN
        IF NEW.backend_upload_id<>OLD.backend_upload_id THEN
            RAISE EXCEPTION 'multipart abort identity is immutable' USING ERRCODE='23514';
        END IF;
    END IF;
    IF NEW.revision<OLD.revision THEN
        RAISE EXCEPTION 'multipart cleanup revision cannot regress' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_multipart_cleanup_scan BEFORE UPDATE OR DELETE ON multipart_cleanup_scans
FOR EACH ROW EXECUTE FUNCTION protect_multipart_cleanup_progress();
CREATE TRIGGER protect_multipart_cleanup_abort BEFORE UPDATE OR DELETE ON multipart_cleanup_aborts
FOR EACH ROW EXECUTE FUNCTION protect_multipart_cleanup_progress();
