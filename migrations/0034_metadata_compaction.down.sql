-- Sealed payloads may have been partially cleared by a trusted SQL writer
-- before a final receipt exists. Any seal therefore prevents downgrade.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM metadata_retention_tombstones) THEN
        RAISE EXCEPTION 'metadata expiry authority prevents compaction downgrade' USING ERRCODE='23514';
    END IF;
END $$;
DROP TRIGGER metadata_payload_live ON job_events;
DROP TRIGGER metadata_payload_live ON job_queue_blockers;
DROP TRIGGER metadata_payload_live ON job_inputs;
DROP TRIGGER metadata_payload_live ON attempt_completions;
DROP TRIGGER metadata_payload_live ON log_segments;
DROP TRIGGER metadata_payload_live ON completion_artifacts;
DROP TABLE metadata_compactions;
DROP TABLE metadata_compacted_jobs;
DROP FUNCTION verify_metadata_compaction();
DROP FUNCTION verify_compacted_job();
DROP TRIGGER compacted_accepted_manifest_identity ON attempt_completions;
DROP FUNCTION check_compacted_accepted_manifest();
DROP TRIGGER protect_completion ON attempt_completions;
CREATE TRIGGER protect_completion BEFORE UPDATE ON attempt_completions
FOR EACH ROW EXECUTE FUNCTION protect_artifact_record();
DROP TRIGGER protect_log_segment ON log_segments;
CREATE TRIGGER protect_log_segment BEFORE UPDATE ON log_segments
FOR EACH ROW EXECUTE FUNCTION protect_artifact_record();
ALTER TABLE log_segments DROP CONSTRAINT log_range_compaction_pair;
DROP INDEX pending_metadata_log_payloads;
ALTER TABLE log_segments ALTER COLUMN first_sequence SET NOT NULL;
ALTER TABLE log_segments ALTER COLUMN last_sequence SET NOT NULL;
DROP FUNCTION protect_compacted_completion();
DROP FUNCTION protect_compacted_log();
DROP FUNCTION require_live_metadata_payload();


CREATE OR REPLACE FUNCTION protect_job_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.id,OLD.project_id,OLD.spec,OLD.spec_hash,OLD.cpu_millis,OLD.memory_mib,OLD.scratch_mib,OLD.sweep_id,OLD.sweep_index)
        IS DISTINCT FROM (NEW.id,NEW.project_id,NEW.spec,NEW.spec_hash,NEW.cpu_millis,NEW.memory_mib,NEW.scratch_mib,NEW.sweep_id,NEW.sweep_index) THEN
        RAISE EXCEPTION 'job specifications are immutable; submit a new job' USING ERRCODE='23514';
    END IF;
    IF OLD.state IN ('SUCCEEDED','FAILED','CANCELLED') AND
        (OLD.state,OLD.accepted_attempt_id,OLD.accepted_manifest,OLD.cancel_requested,OLD.attempt_counter)
        IS DISTINCT FROM (NEW.state,NEW.accepted_attempt_id,NEW.accepted_manifest,NEW.cancel_requested,NEW.attempt_counter) THEN
        RAISE EXCEPTION 'terminal job outcomes are immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION protect_sweep_record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: admitted matrix and concurrency policy stay fixed while child
    -- state changes; a new sweep is required for a different experiment.
    RAISE EXCEPTION 'sweep records are immutable' USING ERRCODE='23514';
END $$;

CREATE OR REPLACE FUNCTION protect_job_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- INVARIANT: retries and replays keep the exact registered dataset version
    -- admitted with the job, even if a control-plane write is attempted later.
    RAISE EXCEPTION 'job input bindings are immutable' USING ERRCODE='23514';
END $$;

DROP FUNCTION metadata_payload_expired(uuid);
