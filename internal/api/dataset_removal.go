package api

import (
	"errors"
	"io"
	"net/http"
	"strings"

	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
)

func (s *Server) removeDataset(w http.ResponseWriter, r *http.Request, p store.Principal) {
	if !p.Allows(store.RoleOperator) {
		fail(w, 403, "FORBIDDEN", "operator permission required", false)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/v1/datasets/")
	parsed, err := uuid.Parse(id)
	if err != nil || parsed == uuid.Nil || parsed.String() != id {
		fail(w, 404, "NOT_FOUND", "dataset not found", false)
		return
	}
	// No force mode exists: ignored options must not imply that references can
	// be bypassed or that immutable bytes have already been physically deleted.
	if r.URL.RawQuery != "" || r.URL.ForceQuery {
		fail(w, 400, "INVALID_ARGUMENT", "dataset removal accepts no query parameters", false)
		return
	}
	if _, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 0)); err != nil {
		fail(w, 400, "INVALID_ARGUMENT", "dataset removal requires an empty body", false)
		return
	}
	result, err := store.RequestDatasetRemoval(r.Context(), s.pool, p, id)
	if errors.Is(err, store.ErrUnauthorized) {
		fail(w, 401, "UNAUTHENTICATED", "operator authorization no longer valid", false)
		return
	}
	if err != nil {
		s.storeError(w, err)
		return
	}
	writeJSON(w, 200, result)
}
