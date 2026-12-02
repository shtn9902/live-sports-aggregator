package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"live-sports-aggregator/internal/domain"
)

const maxWebhookBodyBytes = 1 << 20 // 1 MiB

// Repository defines the persistence operations required by the HTTP API.
type Repository interface {
	Ping(ctx context.Context) error
	IngestPushEvent(ctx context.Context, event domain.PushEvent) (duplicate bool, err error)
	ListMatches(ctx context.Context, primaryProvider string) ([]domain.MatchSummary, error)
	GetMatch(ctx context.Context, matchID, primaryProvider string) (domain.MatchDetail, error)
	GetMatchScore(ctx context.Context, matchID, primaryProvider string) (domain.ScoreResponse, error)
	GetMatchCommentary(ctx context.Context, matchID, primaryProvider string) (domain.CommentaryResponse, error)
}

// Handler wires the aggregator HTTP routes using Go 1.22+ ServeMux.
type Handler struct {
	repo            Repository
	primaryProvider string
	logger          *slog.Logger
	mux             *http.ServeMux
}

// NewHandler constructs a configured HTTP handler for the aggregator API.
func NewHandler(repo Repository, primaryProvider string, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	h := &Handler{
		repo:            repo,
		primaryProvider: primaryProvider,
		logger:          logger,
		mux:             http.NewServeMux(),
	}
	h.routes()
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) routes() {
	h.mux.HandleFunc("GET /health", h.handleHealth)
	h.mux.HandleFunc("POST /webhooks/provider-a", h.handleProviderAWebhook)
	h.mux.HandleFunc("GET /matches", h.handleListMatches)
	h.mux.HandleFunc("GET /matches/{id}", h.handleGetMatch)
	h.mux.HandleFunc("GET /matches/{id}/score", h.handleGetMatchScore)
	h.mux.HandleFunc("GET /matches/{id}/commentary", h.handleGetMatchCommentary)
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := h.repo.Ping(r.Context()); err != nil {
		h.logger.Error("health check failed", "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "unhealthy",
			"error":  "database unreachable",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleProviderAWebhook(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxWebhookBodyBytes)
	defer r.Body.Close()

	var event domain.PushEvent
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&event); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	// Ensure there is no trailing garbage after the first JSON object.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "unexpected trailing data in JSON payload")
		return
	}

	if err := event.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	duplicate, err := h.repo.IngestPushEvent(r.Context(), event)
	if err != nil {
		if errors.Is(err, domain.ErrUnknownProviderMatch) {
			writeError(w, http.StatusNotFound, "unknown provider match")
			return
		}
		h.logger.Error("failed to ingest push event",
			"provider", event.Provider,
			"delivery_id", event.DeliveryID,
			"provider_match_id", event.ProviderMatchID,
			"error", err,
		)
		writeError(w, http.StatusInternalServerError, "failed to persist event")
		return
	}

	status := "accepted"
	if duplicate {
		status = "duplicate"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    status,
		"duplicate": duplicate,
	})
}

func (h *Handler) handleListMatches(w http.ResponseWriter, r *http.Request) {
	matches, err := h.repo.ListMatches(r.Context(), h.primaryProvider)
	if err != nil {
		h.logger.Error("failed to list matches", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to list matches")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"matches": matches})
}

func (h *Handler) handleGetMatch(w http.ResponseWriter, r *http.Request) {
	matchID := r.PathValue("id")
	detail, err := h.repo.GetMatch(r.Context(), matchID, h.primaryProvider)
	if err != nil {
		if errors.Is(err, domain.ErrMatchNotFound) {
			writeError(w, http.StatusNotFound, "match not found")
			return
		}
		h.logger.Error("failed to get match", "match_id", matchID, "error", err)
		writeError(w, http.StatusInternalServerError, "failed to load match")
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (h *Handler) handleGetMatchScore(w http.ResponseWriter, r *http.Request) {
	matchID := r.PathValue("id")
	score, err := h.repo.GetMatchScore(r.Context(), matchID, h.primaryProvider)
	if err != nil {
		if errors.Is(err, domain.ErrMatchNotFound) {
			writeError(w, http.StatusNotFound, "match not found")
			return
		}
		h.logger.Error("failed to get match score", "match_id", matchID, "error", err)
		writeError(w, http.StatusInternalServerError, "failed to load match score")
		return
	}
	writeJSON(w, http.StatusOK, score)
}

func (h *Handler) handleGetMatchCommentary(w http.ResponseWriter, r *http.Request) {
	matchID := r.PathValue("id")
	commentary, err := h.repo.GetMatchCommentary(r.Context(), matchID, h.primaryProvider)
	if err != nil {
		if errors.Is(err, domain.ErrMatchNotFound) {
			writeError(w, http.StatusNotFound, "match not found")
			return
		}
		h.logger.Error("failed to get match commentary", "match_id", matchID, "error", err)
		writeError(w, http.StatusInternalServerError, "failed to load match commentary")
		return
	}
	writeJSON(w, http.StatusOK, commentary)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}
