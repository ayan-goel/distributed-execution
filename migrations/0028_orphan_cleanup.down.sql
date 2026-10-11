-- Retain discovery and retry evidence once external deletion may have begun.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM orphan_cleanup_scans) OR
       EXISTS (SELECT 1 FROM orphan_version_tombstones WHERE last_attempt_at IS NOT NULL) THEN
        RAISE EXCEPTION 'orphan cleanup progress prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TABLE orphan_cleanup_scans;
DROP FUNCTION protect_orphan_cleanup_scan();
DROP INDEX orphan_cleanup_retry;
ALTER TABLE orphan_version_tombstones DROP COLUMN last_attempt_at;
