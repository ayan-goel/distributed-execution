-- Aborting an upload is external and irreversible. Downgrade cannot erase the
-- durable authority needed to retry uncertain or late storage outcomes.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM multipart_cleanup_tombstones) THEN
        RAISE EXCEPTION 'multipart cleanup state prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TRIGGER reject_binding_after_multipart_cleanup ON artifact_multipart_uploads;
DROP FUNCTION reject_binding_after_multipart_cleanup();
DROP TABLE multipart_cleanup_tombstones;
DROP FUNCTION protect_multipart_cleanup_tombstone();
DROP FUNCTION require_multipart_cleanup_eligibility();
