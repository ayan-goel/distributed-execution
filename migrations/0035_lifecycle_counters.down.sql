-- Downgrade discards operational totals only. Execution ownership, immutable
-- outcomes, and cleanup authority remain unchanged; re-upgrade starts new totals.
DROP TABLE platform_lifecycle_counters;
