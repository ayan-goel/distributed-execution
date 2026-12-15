-- GPU execution adds tables instead of columns so CPU-only rows, row-level
-- rollback audits and existing registration/spec hashes keep their exact shape.

-- Operator-provisioned per-host device ceiling. No row means zero: a worker
-- that reports devices without authorization fails registration.
CREATE TABLE worker_gpu_limits (
    worker_id uuid PRIMARY KEY REFERENCES worker_authorizations(worker_id),
    gpu_limit integer NOT NULL CHECK (gpu_limit BETWEEN 1 AND 64)
);

-- Per-project whole-device quota. No row means zero, so GPU access is an
-- explicit operator grant and CPU-only projects cannot consume shared devices.
CREATE TABLE project_gpu_quotas (
    project_id uuid PRIMARY KEY REFERENCES projects(id),
    gpu_quota integer NOT NULL CHECK (gpu_quota BETWEEN 1 AND 4096)
);

-- Devices keyed by their stable UUID. A new session marks absent devices
-- not present instead of deleting them, because a reservation from an older
-- session may still hold a device until its cleanup is confirmed.
CREATE TABLE worker_gpus (
    worker_id uuid NOT NULL REFERENCES workers(id),
    uuid text NOT NULL CHECK (uuid ~ '^GPU-[0-9A-Fa-f-]{8,64}$'),
    device_index integer NOT NULL CHECK (device_index BETWEEN 0 AND 63),
    model text NOT NULL CHECK (model ~ '^[A-Za-z0-9][A-Za-z0-9 _.()/+-]{0,127}$'),
    memory_mib bigint NOT NULL CHECK (memory_mib BETWEEN 1 AND 16777216),
    compute_capability integer NOT NULL CHECK (compute_capability BETWEEN 10 AND 999),
    present boolean NOT NULL DEFAULT true,
    PRIMARY KEY(worker_id,uuid)
);

-- Concrete devices held by one attempt. A device is busy while its reservation
-- is active or quarantined; release follows the existing reservation state, so
-- no cleanup path needs a GPU-specific write.
CREATE TABLE reservation_gpus (
    attempt_id uuid NOT NULL REFERENCES reservations(attempt_id),
    worker_id uuid NOT NULL,
    gpu_uuid text NOT NULL,
    PRIMARY KEY(attempt_id,gpu_uuid),
    FOREIGN KEY(worker_id,gpu_uuid) REFERENCES worker_gpus(worker_id,uuid)
);
CREATE INDEX reservation_gpus_device ON reservation_gpus(worker_id,gpu_uuid);

-- INVARIANT: one device belongs to at most one live reservation, and only to a
-- reservation on its own host. Acquisition already serializes on the worker row;
-- this trigger keeps a future writer from double-assigning a device.
CREATE FUNCTION reservation_gpus_exclusive() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM reservations r WHERE r.attempt_id=NEW.attempt_id AND r.worker_id=NEW.worker_id AND r.state='active') THEN
        RAISE EXCEPTION 'GPU reservation requires an active reservation on the same worker' USING ERRCODE='23514';
    END IF;
    IF EXISTS (SELECT 1 FROM reservation_gpus g JOIN reservations r ON r.attempt_id=g.attempt_id
        WHERE g.worker_id=NEW.worker_id AND g.gpu_uuid=NEW.gpu_uuid AND g.attempt_id<>NEW.attempt_id
        AND r.state IN ('active','quarantined')) THEN
        RAISE EXCEPTION 'GPU device is already reserved' USING ERRCODE='23505';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER reservation_gpus_exclusive BEFORE INSERT OR UPDATE ON reservation_gpus
    FOR EACH ROW EXECUTE FUNCTION reservation_gpus_exclusive();
