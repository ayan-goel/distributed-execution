-- Preserve frozen registered-version exclusions and pending cleanup authority.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM dataset_orphan_upload_tombstones) THEN
        RAISE EXCEPTION 'dataset orphan cleanup state prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TRIGGER reject_dataset_registration_after_orphan_cleanup ON datasets;
DROP FUNCTION reject_dataset_registration_after_orphan_cleanup();
DROP TABLE dataset_orphan_upload_tombstones;
DROP FUNCTION require_dataset_orphan_eligibility();
