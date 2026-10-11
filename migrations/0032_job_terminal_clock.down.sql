-- No expiry authority depends on this clock yet. Re-upgrade conservatively
-- restarts legacy retention rather than guessing a lost completion timestamp.
DROP TRIGGER protect_job_terminal_clock ON jobs;
DROP FUNCTION protect_job_terminal_clock();
DROP INDEX terminal_job_retention;
ALTER TABLE jobs DROP CONSTRAINT jobs_terminal_clock;
ALTER TABLE jobs DROP COLUMN terminal_at;
