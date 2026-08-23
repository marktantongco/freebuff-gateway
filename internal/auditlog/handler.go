package auditlog

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// Handler provides HTTP endpoints for querying audit logs.
type Handler struct {
	store *Store
}

// NewHandler creates a new audit log HTTP handler.
func NewHandler(store *Store) *Handler {
	return &Handler{store: store}
}

// HandleList handles GET /api/admin/audit-logs
func (h *Handler) HandleList(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 50
	}

	category := q.Get("category")
	severity := q.Get("severity")

	var events []*Event
	switch {
	case category != "":
		events = h.store.ByCategory(Category(category), limit)
	case severity != "":
		events = h.store.BySeverity(Severity(severity), limit)
	default:
		events = h.store.Recent(limit)
	}

	json.NewEncoder(w).Encode(map[string]any{
		"events": events,
		"count":  len(events),
	})
}

// HandleTakeoverAttempts handles GET /api/admin/audit-logs/takeover
func (h *Handler) HandleTakeoverAttempts(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 50
	}

	events := h.store.TakeoverAttempts(limit)
	json.NewEncoder(w).Encode(map[string]any{
		"events": events,
		"count":  len(events),
	})
}

// HandleStats handles GET /api/admin/audit-logs/stats
func (h *Handler) HandleStats(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(h.store.Stats())
}

// RegisterRoutes registers all audit log routes on the given mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux, authMiddleware func(http.HandlerFunc) http.HandlerFunc) {
	mux.HandleFunc("GET /api/admin/audit-logs", authMiddleware(h.HandleList))
	mux.HandleFunc("GET /api/admin/audit-logs/takeover", authMiddleware(h.HandleTakeoverAttempts))
	mux.HandleFunc("GET /api/admin/audit-logs/stats", authMiddleware(h.HandleStats))
}
