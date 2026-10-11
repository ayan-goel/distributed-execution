-- Deletion can be irreversible or uncertain; downgrade must retain its durable
-- key/version authority and verified-version exclusion evidence.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM orphan_upload_tombstones) THEN
        RAISE EXCEPTION 'orphan cleanup state prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TABLE orphan_version_tombstones;
DROP FUNCTION protect_orphan_version_tombstone();
DROP FUNCTION require_orphan_version_eligibility();
DROP TRIGGER reject_publication_after_orphan_cleanup ON artifacts;
DROP FUNCTION reject_publication_after_orphan_cleanup();
DROP TABLE orphan_upload_tombstones;
DROP FUNCTION protect_orphan_upload_tombstone();
DROP FUNCTION require_orphan_upload_eligibility();
