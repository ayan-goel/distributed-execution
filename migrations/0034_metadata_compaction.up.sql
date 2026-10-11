-- A seal irreversibly hides the scope. Payload batches can commit independently;
-- receipts certify completion without discarding replay or cleanup authority.
CREATE TABLE metadata_compacted_jobs (
    job_id uuid PRIMARY KEY REFERENCES jobs(id),
    scope_kind text NOT NULL,
    scope_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    FOREIGN KEY(scope_kind,scope_id) REFERENCES metadata_retention_tombstones(scope_kind,scope_id)
);
CREATE TABLE metadata_compactions (
    scope_kind text NOT NULL,
    scope_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    PRIMARY KEY(scope_kind,scope_id),
    FOREIGN KEY(scope_kind,scope_id) REFERENCES metadata_retention_tombstones(scope_kind,scope_id)
);
CREATE INDEX compacted_jobs_scope ON metadata_compacted_jobs(scope_kind,scope_id);

CREATE FUNCTION metadata_payload_expired(owner_job uuid) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE owner_sweep uuid;
BEGIN
    -- A pinned snapshot can miss a seal committed while waiting for its job.
    -- Payload writers must see that decision before publishing or clearing data.
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'metadata payload writes require read committed' USING ERRCODE='25001';
    END IF;
    SELECT sweep_id INTO owner_sweep FROM jobs WHERE id=owner_job FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'metadata payload requires an admitted job' USING ERRCODE='23503';
    END IF;
    RETURN EXISTS(SELECT 1 FROM metadata_retention_tombstones
        WHERE job_id=owner_job OR sweep_id=owner_sweep);
END $$;

CREATE FUNCTION require_live_metadata_payload() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_job uuid;
BEGIN
    IF TG_TABLE_NAME IN ('log_segments','completion_artifacts') THEN
        SELECT job_id INTO owner_job FROM attempts WHERE id=NEW.attempt_id;
    ELSE
        owner_job := NEW.job_id;
        IF TG_OP='UPDATE' AND OLD.job_id IS DISTINCT FROM NEW.job_id THEN
            -- Rebinding cannot move an expired payload into a live job.
            IF metadata_payload_expired(OLD.job_id) THEN
                RAISE EXCEPTION 'metadata payload expired' USING ERRCODE='23514',CONSTRAINT='metadata_payload_live';
            END IF;
        END IF;
    END IF;
    IF metadata_payload_expired(owner_job) THEN
        RAISE EXCEPTION 'metadata payload expired' USING ERRCODE='23514',CONSTRAINT='metadata_payload_live';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER metadata_payload_live BEFORE INSERT OR UPDATE ON job_events
FOR EACH ROW EXECUTE FUNCTION require_live_metadata_payload();
CREATE TRIGGER metadata_payload_live BEFORE INSERT OR UPDATE ON job_queue_blockers
FOR EACH ROW EXECUTE FUNCTION require_live_metadata_payload();
CREATE TRIGGER metadata_payload_live BEFORE INSERT ON job_inputs
FOR EACH ROW EXECUTE FUNCTION require_live_metadata_payload();
CREATE TRIGGER metadata_payload_live BEFORE INSERT ON attempt_completions
FOR EACH ROW EXECUTE FUNCTION require_live_metadata_payload();
CREATE TRIGGER metadata_payload_live BEFORE INSERT ON log_segments
FOR EACH ROW EXECUTE FUNCTION require_live_metadata_payload();
CREATE TRIGGER metadata_payload_live BEFORE INSERT ON completion_artifacts
FOR EACH ROW EXECUTE FUNCTION require_live_metadata_payload();

CREATE OR REPLACE FUNCTION protect_job_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.id,OLD.project_id,OLD.spec_hash,OLD.cpu_millis,OLD.memory_mib,OLD.scratch_mib,OLD.sweep_id,OLD.sweep_index)
        IS DISTINCT FROM (NEW.id,NEW.project_id,NEW.spec_hash,NEW.cpu_millis,NEW.memory_mib,NEW.scratch_mib,NEW.sweep_id,NEW.sweep_index) THEN
        RAISE EXCEPTION 'job identity is immutable' USING ERRCODE='23514';
    END IF;
    -- INVARIANT: sealed payloads can only be cleared, never restored. Outcome,
    -- hashes, lineage, ownership, and accounting remain protected independently.
    IF OLD.spec IS DISTINCT FROM NEW.spec AND (NEW.spec<>'{}' OR NOT metadata_payload_expired(OLD.id)) THEN
        RAISE EXCEPTION 'job specifications are immutable' USING ERRCODE='23514';
    END IF;
    IF OLD.state IN ('SUCCEEDED','FAILED','CANCELLED') THEN
        IF (OLD.state,OLD.accepted_attempt_id,OLD.cancel_requested,OLD.attempt_counter)
            IS DISTINCT FROM (NEW.state,NEW.accepted_attempt_id,NEW.cancel_requested,NEW.attempt_counter) OR
            (OLD.accepted_manifest IS DISTINCT FROM NEW.accepted_manifest AND
                (NEW.accepted_manifest IS DISTINCT FROM '{}'::jsonb OR NOT metadata_payload_expired(OLD.id))) THEN
            RAISE EXCEPTION 'terminal job outcomes are immutable' USING ERRCODE='23514';
        END IF;
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION protect_sweep_record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'sweep identity is immutable' USING ERRCODE='23514';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' OR
        (to_jsonb(OLD)-'spec'-'name') IS DISTINCT FROM (to_jsonb(NEW)-'spec'-'name') OR
        NEW.spec<>'{}' OR NEW.name<>'[expired]' OR
        NOT EXISTS(SELECT 1 FROM metadata_retention_tombstones WHERE sweep_id=OLD.id) THEN
        RAISE EXCEPTION 'sweep records are immutable except expired payload clearing' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION protect_compacted_completion() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Keep completion UUID/digest/outcome for uncertain worker replies forever.
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'completion identity is immutable' USING ERRCODE='23514';
    END IF;
    IF (to_jsonb(OLD)-'manifest_json') IS DISTINCT FROM (to_jsonb(NEW)-'manifest_json') OR
        NEW.manifest_json<>convert_to('{}','UTF8') OR NOT metadata_payload_expired(OLD.job_id) THEN
        RAISE EXCEPTION 'completion permits only expired manifest clearing' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER protect_completion ON attempt_completions;
CREATE TRIGGER protect_completion BEFORE UPDATE OR DELETE ON attempt_completions
FOR EACH ROW EXECUTE FUNCTION protect_compacted_completion();

CREATE FUNCTION check_compacted_accepted_manifest() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Clearing either canonical copy must preserve equality at commit, including
    -- trusted SQL writers that bypass the compactor's paired updates.
    IF EXISTS(SELECT 1 FROM jobs j JOIN attempt_completions c ON c.attempt_id=j.accepted_attempt_id
        WHERE j.id=NEW.job_id AND c.attempt_id=NEW.attempt_id AND
            j.accepted_manifest IS DISTINCT FROM convert_from(c.manifest_json,'UTF8')::jsonb) THEN
        RAISE EXCEPTION 'accepted manifest must match compacted completion' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER compacted_accepted_manifest_identity AFTER UPDATE ON attempt_completions
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_compacted_accepted_manifest();

-- Preserve compact registration identity/hash while reclaiming ranges and gaps.
-- Both endpoints are absent together, and only sealed rows may reach that state.
ALTER TABLE log_segments ALTER COLUMN first_sequence DROP NOT NULL;
ALTER TABLE log_segments ALTER COLUMN last_sequence DROP NOT NULL;
ALTER TABLE log_segments ADD CONSTRAINT log_range_compaction_pair CHECK (
    (first_sequence IS NULL)=(last_sequence IS NULL) AND (first_sequence IS NOT NULL OR gaps='[]'));
CREATE INDEX pending_metadata_log_payloads ON log_segments(attempt_id,id) WHERE first_sequence IS NOT NULL;
CREATE FUNCTION protect_compacted_log() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        RAISE EXCEPTION 'log registration identity is immutable' USING ERRCODE='23514';
    END IF;
    IF TG_OP='INSERT' THEN
        IF NEW.first_sequence IS NULL OR NEW.last_sequence IS NULL THEN
            RAISE EXCEPTION 'new log registrations require ranges' USING ERRCODE='23514';
        END IF;
    ELSIF (to_jsonb(OLD)-'first_sequence'-'last_sequence'-'gaps') IS DISTINCT FROM
        (to_jsonb(NEW)-'first_sequence'-'last_sequence'-'gaps') OR
        NEW.first_sequence IS NOT NULL OR NEW.last_sequence IS NOT NULL OR NEW.gaps<>'[]' OR
        NOT metadata_payload_expired((SELECT job_id FROM attempts WHERE id=OLD.attempt_id)) THEN
        RAISE EXCEPTION 'logs permit only expired range clearing' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER protect_log_segment ON log_segments;
CREATE TRIGGER protect_log_segment BEFORE INSERT OR UPDATE OR DELETE ON log_segments
FOR EACH ROW EXECUTE FUNCTION protect_compacted_log();

CREATE OR REPLACE FUNCTION protect_job_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Only expired jobs release their frozen input references. Independent live
    -- retry descendants retain their own bindings and continue to block removal.
    IF TG_OP='DELETE' AND metadata_payload_expired(OLD.job_id) THEN RETURN OLD; END IF;
    RAISE EXCEPTION 'job input bindings are immutable before metadata expiry' USING ERRCODE='23514';
END $$;

CREATE FUNCTION verify_compacted_job() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner_sweep uuid; expected_kind text; expected_scope uuid;
BEGIN
    PERFORM pg_advisory_xact_lock(1146310734);
    IF NOT metadata_payload_expired(NEW.job_id) THEN
        RAISE EXCEPTION 'compaction requires sealed metadata' USING ERRCODE='23514';
    END IF;
    SELECT sweep_id INTO owner_sweep FROM jobs WHERE id=NEW.job_id;
    expected_kind := CASE WHEN owner_sweep IS NULL THEN 'JOB' ELSE 'SWEEP' END;
    expected_scope := coalesce(owner_sweep,NEW.job_id);
    IF NEW.scope_kind IS DISTINCT FROM expected_kind OR NEW.scope_id IS DISTINCT FROM expected_scope OR
        EXISTS(SELECT 1 FROM jobs WHERE id=NEW.job_id AND
            (spec<>'{}' OR accepted_manifest IS NOT NULL AND accepted_manifest<>'{}')) OR
        EXISTS(SELECT 1 FROM attempt_completions WHERE job_id=NEW.job_id AND manifest_json<>convert_to('{}','UTF8')) OR
        EXISTS(SELECT 1 FROM log_segments s JOIN attempts a ON a.id=s.attempt_id
            WHERE a.job_id=NEW.job_id AND (s.first_sequence IS NOT NULL OR s.last_sequence IS NOT NULL OR s.gaps<>'[]')) OR
        EXISTS(SELECT 1 FROM job_events WHERE job_id=NEW.job_id) OR
        EXISTS(SELECT 1 FROM job_queue_blockers WHERE job_id=NEW.job_id) OR
        EXISTS(SELECT 1 FROM job_inputs WHERE job_id=NEW.job_id) THEN
        RAISE EXCEPTION 'job compaction receipt requires all reclaimed payloads' USING ERRCODE='23514';
    END IF;
    NEW.created_at := clock_timestamp();
    RETURN NEW;
END $$;
CREATE TRIGGER verify_compacted_job BEFORE INSERT ON metadata_compacted_jobs
FOR EACH ROW EXECUTE FUNCTION verify_compacted_job();

CREATE FUNCTION verify_metadata_compaction() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE sealed_job uuid; sealed_sweep uuid; expected integer; actual integer;
BEGIN
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'metadata compaction requires read committed' USING ERRCODE='25001';
    END IF;
    PERFORM pg_advisory_xact_lock(1146310734);
    SELECT job_id,sweep_id INTO sealed_job,sealed_sweep FROM metadata_retention_tombstones
        WHERE scope_kind=NEW.scope_kind AND scope_id=NEW.scope_id;
    IF NOT FOUND THEN RAISE EXCEPTION 'compaction requires sealed metadata' USING ERRCODE='23514'; END IF;
    expected := 1;
    IF sealed_sweep IS NOT NULL THEN
        SELECT child_count INTO expected FROM sweeps WHERE id=sealed_sweep FOR UPDATE;
        IF EXISTS(SELECT 1 FROM sweeps WHERE id=sealed_sweep AND (spec<>'{}' OR name<>'[expired]')) THEN
            RAISE EXCEPTION 'sweep payload remains' USING ERRCODE='23514';
        END IF;
    END IF;
    SELECT count(*) INTO actual FROM metadata_compacted_jobs
        WHERE scope_kind=NEW.scope_kind AND scope_id=NEW.scope_id;
    IF actual<>expected THEN RAISE EXCEPTION 'scope compaction is incomplete' USING ERRCODE='23514'; END IF;
    NEW.created_at := clock_timestamp();
    RETURN NEW;
END $$;
CREATE TRIGGER verify_metadata_compaction BEFORE INSERT ON metadata_compactions
FOR EACH ROW EXECUTE FUNCTION verify_metadata_compaction();
CREATE TRIGGER protect_compacted_job BEFORE UPDATE OR DELETE ON metadata_compacted_jobs
FOR EACH ROW EXECUTE FUNCTION protect_metadata_retention_tombstone();
CREATE TRIGGER protect_metadata_compaction BEFORE UPDATE OR DELETE ON metadata_compactions
FOR EACH ROW EXECUTE FUNCTION protect_metadata_retention_tombstone();
