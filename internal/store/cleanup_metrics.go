package store

// Count admitted cleanup targets rather than reimplement retention eligibility.
// Inventory is measured in due sealed keys; it cannot establish object counts
// or bytes until the executor persists discovery from the storage backend.
const cleanupSnapshotColumns = `,
	jsonb_build_object(
		'artifact_versions',(SELECT count(*) FROM artifact_tombstones WHERE deleted_at IS NULL),
		'dataset_versions',(SELECT count(*) FROM dataset_tombstones WHERE deleted_at IS NULL),
		'multipart_aborts',(SELECT count(*) FROM multipart_cleanup_aborts WHERE confirmed_at IS NULL),
		'artifact_orphan_versions',(SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NULL),
		'dataset_orphan_versions',(SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NULL)),
	jsonb_build_object(
		'multipart',(SELECT count(*) FROM multipart_cleanup_tombstones t
			LEFT JOIN multipart_cleanup_scans s USING(upload_id)
			WHERE s.upload_id IS NULL OR s.next_scan_at<=statement_timestamp()),
		'artifact_orphans',(SELECT count(*) FROM orphan_upload_tombstones t
			LEFT JOIN orphan_cleanup_scans s USING(upload_id)
			WHERE s.upload_id IS NULL OR s.next_scan_at<=statement_timestamp()),
		'dataset_orphans',(SELECT count(*) FROM dataset_orphan_upload_tombstones t
			LEFT JOIN dataset_orphan_cleanup_scans s USING(upload_id)
			WHERE t.cleanup_after<=statement_timestamp()
			AND (s.upload_id IS NULL OR s.next_scan_at<=statement_timestamp()))),
	(SELECT count(*) FROM metadata_retention_tombstones t
		WHERE NOT EXISTS(SELECT 1 FROM metadata_compactions c
			WHERE c.scope_kind=t.scope_kind AND c.scope_id=t.scope_id))`
