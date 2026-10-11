package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

type DatasetRemoval struct {
	DatasetID string     `json:"datasetId"`
	Name      string     `json:"name"`
	RemovedAt time.Time  `json:"removedAt"`
	DeletedAt *time.Time `json:"deletedAt"`
	Replayed  bool       `json:"replayed"`
}

func (c *Client) RemoveDataset(ctx context.Context, id string) (DatasetRemoval, error) {
	if !downloadUUID(id) {
		return DatasetRemoval{}, errors.New("dataset ID must be a canonical UUID")
	}
	body, err := c.requestBody(ctx, http.MethodDelete, "/v1/datasets/"+id, nil, "")
	if err != nil {
		return DatasetRemoval{}, err
	}
	var result DatasetRemoval
	if json.Unmarshal(body, &result) != nil || result.DatasetID != id || !artifactName.MatchString(result.Name) || result.RemovedAt.IsZero() ||
		result.DeletedAt != nil && (result.DeletedAt.IsZero() || result.DeletedAt.Before(result.RemovedAt)) {
		return DatasetRemoval{}, errors.New("invalid dataset removal response")
	}
	return result, nil
}
