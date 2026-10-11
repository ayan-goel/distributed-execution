package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrDatasetRemoved = errors.New("dataset removed")
var ErrDatasetInUse = errors.New("dataset is referenced by retained jobs")

type DatasetRemoval struct {
	DatasetID string     `json:"datasetId"`
	Name      string     `json:"name"`
	RemovedAt time.Time  `json:"removedAt"`
	DeletedAt *time.Time `json:"deletedAt"`
	Replayed  bool       `json:"replayed"`
}

func RequestDatasetRemoval(ctx context.Context, pool *pgxpool.Pool, p Principal, id string) (DatasetRemoval, error) {
	if !p.Allows(RoleOperator) || !canonicalUUID(p.ProjectID) || !canonicalUUID(p.TokenID) {
		return DatasetRemoval{}, ErrUnauthorized
	}
	if !canonicalUUID(id) {
		return DatasetRemoval{}, ErrNotFound
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return DatasetRemoval{}, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='10s'"); err != nil {
		return DatasetRemoval{}, err
	}
	var authorized bool
	// Hold live authorization through the mutation, including token revocation
	// and project disablement that may follow the HTTP authentication check.
	err = tx.QueryRow(ctx, `SELECT true FROM api_tokens t JOIN projects p ON p.id=t.project_id
        WHERE t.id=$1 AND p.id=$2 AND t.role='operator' AND t.revoked_at IS NULL AND p.enabled
        FOR SHARE OF t,p`, p.TokenID, p.ProjectID).Scan(&authorized)
	if errors.Is(err, pgx.ErrNoRows) {
		return DatasetRemoval{}, ErrUnauthorized
	}
	if err != nil {
		return DatasetRemoval{}, err
	}
	result := DatasetRemoval{DatasetID: id}
	err = tx.QueryRow(ctx, "SELECT name FROM datasets WHERE id=$1 AND project_id=$2 FOR UPDATE", id, p.ProjectID).Scan(&result.Name)
	if errors.Is(err, pgx.ErrNoRows) {
		return DatasetRemoval{}, ErrNotFound
	}
	if err != nil {
		return DatasetRemoval{}, err
	}
	var referenced bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM job_inputs WHERE dataset_id=$1)", id).Scan(&referenced); err != nil {
		return DatasetRemoval{}, err
	}
	if referenced {
		return DatasetRemoval{}, ErrDatasetInUse
	}
	// AVAILABLE -> REMOVED blocks new bindings before asynchronous deletion.
	// The trigger repeats the reference check under the same dataset ownership lock.
	inserted, err := tx.Exec(ctx, "INSERT INTO dataset_tombstones(dataset_id) VALUES($1) ON CONFLICT DO NOTHING", id)
	if err != nil {
		return DatasetRemoval{}, err
	}
	result.Replayed = inserted.RowsAffected() == 0
	if err := tx.QueryRow(ctx, "SELECT removed_at,deleted_at FROM dataset_tombstones WHERE dataset_id=$1", id).Scan(&result.RemovedAt, &result.DeletedAt); err != nil {
		return DatasetRemoval{}, err
	}
	if !result.Replayed {
		if _, err := tx.Exec(ctx, "INSERT INTO audit_events(project_id,token_id,action) VALUES($1,$2,$3)", p.ProjectID, p.TokenID, "DATASET_REMOVED:"+id); err != nil {
			return DatasetRemoval{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return DatasetRemoval{}, err
	}
	result.RemovedAt = result.RemovedAt.UTC()
	return result, nil
}

func datasetBindingError(err error) error {
	var databaseError *pgconn.PgError
	if errors.As(err, &databaseError) && databaseError.ConstraintName == "dataset_not_removed" {
		return ErrDatasetRemoved
	}
	return err
}

func CheckDatasetUploadAvailable(ctx context.Context, db rowQuerier, project, upload string) error {
	var removed bool
	if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM datasets d JOIN dataset_tombstones t ON t.dataset_id=d.id
        WHERE d.project_id=$1 AND d.upload_id=$2)`, project, upload).Scan(&removed); err != nil {
		return err
	}
	if removed {
		return ErrDatasetRemoved
	}
	return nil
}
