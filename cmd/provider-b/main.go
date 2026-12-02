package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"live-sports-aggregator/internal/domain"
)

const (
	providerBMatchID = "b-match-1001"
	maxStep          = 4
)

type providerBServer struct {
	mu          sync.Mutex
	step        int
	autoAdvance bool
	seenScore   bool
	seenComm    bool
	logger      *slog.Logger
}

func newProviderBServer(autoAdvance bool, logger *slog.Logger) *providerBServer {
	return &providerBServer{
		autoAdvance: autoAdvance,
		logger:      logger,
	}
}

func (s *providerBServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /provider/matches/{id}/score", s.handleScore)
	mux.HandleFunc("GET /provider/matches/{id}/commentary", s.handleCommentary)
	mux.HandleFunc("POST /provider/control/step", s.handleStep)
	mux.HandleFunc("POST /provider/control/set-step", s.handleSetStep)
	return mux
}

func (s *providerBServer) handleScore(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("id") != providerBMatchID {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown match"})
		return
	}

	s.mu.Lock()
	step := s.step
	s.seenScore = true
	s.maybeAdvanceLocked()
	s.mu.Unlock()

	if step == 4 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "provider-b temporary outage"})
		return
	}

	writeJSON(w, http.StatusOK, scoreForStep(step))
}

func (s *providerBServer) handleCommentary(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("id") != providerBMatchID {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown match"})
		return
	}

	s.mu.Lock()
	step := s.step
	s.seenComm = true
	s.maybeAdvanceLocked()
	s.mu.Unlock()

	if step == 4 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "provider-b temporary outage"})
		return
	}

	writeJSON(w, http.StatusOK, commentaryForStep(step))
}

func (s *providerBServer) handleStep(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.step < maxStep {
		s.step++
	}
	s.seenScore = false
	s.seenComm = false
	step := s.step
	s.mu.Unlock()

	s.logger.Info("provider-b stepped", "step", step)
	writeJSON(w, http.StatusOK, map[string]int{"step": step})
}

func (s *providerBServer) handleSetStep(w http.ResponseWriter, r *http.Request) {
	raw := r.URL.Query().Get("step")
	step, err := strconv.Atoi(raw)
	if err != nil || step < 0 || step > maxStep {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "step must be an integer between 0 and 4"})
		return
	}

	s.mu.Lock()
	s.step = step
	s.seenScore = false
	s.seenComm = false
	s.mu.Unlock()

	s.logger.Info("provider-b step set", "step", step)
	writeJSON(w, http.StatusOK, map[string]int{"step": step})
}

// maybeAdvanceLocked advances to the next step only after both score and commentary
// endpoints have been polled for the current step.
func (s *providerBServer) maybeAdvanceLocked() {
	if !s.autoAdvance {
		return
	}
	if s.seenScore && s.seenComm {
		s.seenScore = false
		s.seenComm = false
		if s.step < maxStep {
			s.step++
			s.logger.Info("provider-b auto-advanced", "next_step", s.step)
		}
	}
}

func scoreForStep(step int) domain.ProviderScorePayload {
	base := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	ts := func(sec int) *time.Time {
		t := base.Add(time.Duration(sec) * time.Second)
		return &t
	}

	switch step {
	case 0, 1:
		return domain.ProviderScorePayload{
			ProviderMatchID: providerBMatchID,
			Sequence:        10,
			Revision:        1,
			Status:          domain.StatusLive,
			Innings:         1,
			Runs:            42,
			Wickets:         1,
			Overs:           "5.2",
			AsOf:            ts(0),
		}
	case 2:
		return domain.ProviderScorePayload{
			ProviderMatchID: providerBMatchID,
			Sequence:        11,
			Revision:        1,
			Status:          domain.StatusLive,
			Innings:         1,
			Runs:            46,
			Wickets:         1,
			Overs:           "5.3",
			AsOf:            ts(10),
		}
	case 3:
		// Stale sequence (9, 1) paired with a newer asOf timestamp: must lose to (11, 1).
		return domain.ProviderScorePayload{
			ProviderMatchID: providerBMatchID,
			Sequence:        9,
			Revision:        1,
			Status:          domain.StatusLive,
			Innings:         1,
			Runs:            41,
			Wickets:         1,
			Overs:           "5.1",
			AsOf:            ts(60),
		}
	default:
		return domain.ProviderScorePayload{}
	}
}

func commentaryForStep(step int) domain.ProviderCommentaryPayload {
	base := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	ts := func(sec int) *time.Time {
		t := base.Add(time.Duration(sec) * time.Second)
		return &t
	}

	switch step {
	case 0, 1:
		return domain.ProviderCommentaryPayload{
			ProviderMatchID: providerBMatchID,
			AsOf:            ts(0),
			Items: []domain.CommentaryItem{
				{
					BallID:     "b-1",
					Sequence:   10,
					Revision:   1,
					Innings:    1,
					Over:       5,
					Ball:       2,
					Text:       "Single to mid-on",
					OccurredAt: ts(0),
				},
			},
		}
	case 2:
		return domain.ProviderCommentaryPayload{
			ProviderMatchID: providerBMatchID,
			AsOf:            ts(10),
			Items: []domain.CommentaryItem{
				{
					BallID:     "b-1",
					Sequence:   10,
					Revision:   2,
					Innings:    1,
					Over:       5,
					Ball:       2,
					Text:       "Single to mid-on (misfield corrected)",
					OccurredAt: ts(0),
				},
				{
					BallID:     "b-2",
					Sequence:   11,
					Revision:   1,
					Innings:    1,
					Over:       5,
					Ball:       3,
					Text:       "FOUR through the covers!",
					OccurredAt: ts(10),
				},
			},
		}
	case 3:
		// Stale revision (1 < 2) with newer asOf timestamp: must not overwrite b-1 revision 2.
		return domain.ProviderCommentaryPayload{
			ProviderMatchID: providerBMatchID,
			AsOf:            ts(60),
			Items: []domain.CommentaryItem{
				{
					BallID:     "b-1",
					Sequence:   10,
					Revision:   1,
					Innings:    1,
					Over:       5,
					Ball:       2,
					Text:       "Stale single text",
					OccurredAt: ts(60),
				},
			},
		}
	default:
		return domain.ProviderCommentaryPayload{}
	}
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	defaultAddr := os.Getenv("HTTP_ADDR")
	if defaultAddr == "" {
		defaultAddr = ":8082"
	}
	defaultAuto := true
	if raw := os.Getenv("AUTO_ADVANCE"); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			defaultAuto = b
		}
	}

	addr := flag.String("addr", defaultAddr, "HTTP listen address")
	autoAdvance := flag.Bool("auto-advance", defaultAuto, "Automatically advance step after each complete poll cycle")
	flag.Parse()

	srvImpl := newProviderBServer(*autoAdvance, logger)
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srvImpl.routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
	}()

	logger.Info("provider-b mock listening", "addr", *addr, "auto_advance", *autoAdvance)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("provider-b server error", "error", err)
		os.Exit(1)
	}
}
