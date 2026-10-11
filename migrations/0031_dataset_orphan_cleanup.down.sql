-- Inventory positions and uncertain deletions remain authority after restart.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM dataset_orphan_cleanup_scans) OR EXISTS(SELECT 1 FROM dataset_orphan_version_tombstones) THEN
        RAISE EXCEPTION 'dataset orphan cleanup progress prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TABLE dataset_orphan_version_tombstones;
DROP FUNCTION require_dataset_orphan_version();
DROP TABLE dataset_orphan_cleanup_scans;
