CREATE TABLE dataset_tombstones (
    dataset_id uuid PRIMARY KEY REFERENCES datasets(id),
    removed_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(removed_at)),
    deleted_at timestamptz CHECK (isfinite(deleted_at) AND deleted_at>=removed_at)
);
CREATE INDEX pending_dataset_deletions ON dataset_tombstones(dataset_id) WHERE deleted_at IS NULL;

CREATE FUNCTION require_unreferenced_dataset() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Reference checks require a fresh snapshot after waiting for ownership.
    -- Older transaction snapshots could miss a reference that just committed.
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'dataset dependencies require read committed' USING ERRCODE='25001';
    END IF;
    -- Serialize removal with input insertion on the immutable dataset row.
    -- Retained history counts as a reference because it can still support retries.
    PERFORM 1 FROM datasets WHERE id=NEW.dataset_id FOR UPDATE;
    IF EXISTS(SELECT 1 FROM job_inputs WHERE dataset_id=NEW.dataset_id) THEN
        RAISE EXCEPTION 'dataset is referenced' USING ERRCODE='23514',CONSTRAINT='dataset_unreferenced';
    END IF;
    IF NEW.deleted_at IS NOT NULL THEN
        RAISE EXCEPTION 'dataset deletion cannot start acknowledged' USING ERRCODE='23514';
    END IF;
    NEW.removed_at := clock_timestamp();
    RETURN NEW;
END $$;
CREATE TRIGGER require_unreferenced_dataset BEFORE INSERT ON dataset_tombstones
FOR EACH ROW EXECUTE FUNCTION require_unreferenced_dataset();

CREATE FUNCTION reject_removed_dataset_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- A stale snapshot could hide a removal even after its row lock releases.
    -- Fail closed rather than permit a new reference to deletion-authorized bytes.
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'dataset dependencies require read committed' USING ERRCODE='25001';
    END IF;
    -- INVARIANT: removal cannot race a new job/sweep input, even when resolution
    -- preceded removal or a writer bypasses the application admission helpers.
    PERFORM 1 FROM datasets WHERE id=NEW.dataset_id AND project_id=NEW.project_id FOR SHARE;
    IF EXISTS(SELECT 1 FROM dataset_tombstones WHERE dataset_id=NEW.dataset_id) THEN
        RAISE EXCEPTION 'dataset removed' USING ERRCODE='23514',CONSTRAINT='dataset_not_removed';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reject_removed_dataset_input BEFORE INSERT ON job_inputs
FOR EACH ROW EXECUTE FUNCTION reject_removed_dataset_input();

CREATE FUNCTION protect_dataset_tombstone() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Preserve exact-version cleanup authority across uncertain storage replies.
    -- Removal is irreversible; acknowledgement can advance only once.
    IF TG_OP='DELETE' OR ROW(NEW.dataset_id,NEW.removed_at) IS DISTINCT FROM ROW(OLD.dataset_id,OLD.removed_at)
       OR OLD.deleted_at IS NOT NULL AND OLD.deleted_at IS DISTINCT FROM NEW.deleted_at THEN
        RAISE EXCEPTION 'dataset removal identity is immutable' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_dataset_tombstone BEFORE UPDATE OR DELETE ON dataset_tombstones
FOR EACH ROW EXECUTE FUNCTION protect_dataset_tombstone();
