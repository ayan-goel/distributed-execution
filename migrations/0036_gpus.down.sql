-- Downgrade removes GPU inventory, grants and device reservations. Run it only
-- after GPU attempts are terminal; CPU reservations and history are unchanged.
DROP TABLE reservation_gpus;
DROP FUNCTION reservation_gpus_exclusive();
DROP TABLE worker_gpus;
DROP TABLE project_gpu_quotas;
DROP TABLE worker_gpu_limits;
