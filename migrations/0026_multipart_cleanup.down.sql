-- A storage request can commit before its reply is recorded. Refuse to erase
-- progress that is still needed to resolve unknown outcomes and late uploads.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM multipart_cleanup_scans) OR EXISTS (SELECT 1 FROM multipart_cleanup_aborts) THEN
        RAISE EXCEPTION 'multipart cleanup progress prevents downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TABLE multipart_cleanup_aborts;
DROP TABLE multipart_cleanup_scans;
DROP FUNCTION protect_multipart_cleanup_progress();
