-- Fixed enums bound both row count and Prometheus cardinality independently of
-- job/project history. Counters commit with their originating lifecycle writes.
CREATE TABLE platform_lifecycle_counters (
    kind text NOT NULL CHECK (kind IN ('attempt_finished','retry_scheduled','lease_expired')),
    reason text NOT NULL CHECK (reason IN ('NONE','WORKER_LOST','RUNTIME_UNAVAILABLE','TRANSFER_FAILED','APPLICATION_EXIT','OOM','STARTUP_TIMEOUT','EXECUTION_TIMEOUT','OUTPUT_INVALID','USER_CANCELLED','FINALIZATION_TIMEOUT')),
    value bigint NOT NULL CHECK (value >= 0),
    PRIMARY KEY (kind,reason),
    CHECK (kind <> 'retry_scheduled' OR reason IN ('WORKER_LOST','RUNTIME_UNAVAILABLE','TRANSFER_FAILED')),
    CHECK (kind <> 'lease_expired' OR reason IN ('WORKER_LOST','USER_CANCELLED','STARTUP_TIMEOUT','EXECUTION_TIMEOUT','FINALIZATION_TIMEOUT'))
);
