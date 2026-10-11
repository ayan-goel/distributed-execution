-- Once expiry fences exist, older binaries cannot safely recreate work from
-- retained payloads. Refuse downgrade instead of silently erasing authority.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM metadata_retention_tombstones) THEN
        RAISE EXCEPTION 'metadata expiry authority prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TRIGGER reject_expired_job_parent ON jobs;
DROP TRIGGER reject_expired_sweep_parent ON sweeps;
DROP FUNCTION reject_expired_metadata_parent();
DROP TABLE metadata_retention_tombstones;
DROP FUNCTION protect_metadata_retention_tombstone();
DROP FUNCTION require_metadata_retention_eligibility();
