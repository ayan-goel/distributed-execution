DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM dataset_tombstones) THEN
        RAISE EXCEPTION 'dataset removal evidence prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TRIGGER reject_removed_dataset_input ON job_inputs;
DROP FUNCTION reject_removed_dataset_input();
DROP TABLE dataset_tombstones;
DROP FUNCTION require_unreferenced_dataset();
DROP FUNCTION protect_dataset_tombstone();
