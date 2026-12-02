package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"live-sports-aggregator/internal/api"
	"live-sports-aggregator/internal/domain"
	"live-sports-aggregator/internal/ingest"
	"live-sports-aggregator/internal/store"
)

func testDatabaseURL() string {
	if u := os.Getenv("DATABASE_URL"); u != "" {
		return u
	}
	return "postgres://postgres:postgres@localhost:5432/sports_aggregator?sslmode=disable"
}

type testEnv struct {
	pool    *pgxpool.Pool
	store   *store.Store
	handler *api.Handler
	server  *httptest.Server
}

func setupTestEnv(t *testing.T, primaryProvider string) *testEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL integration test in -short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := store.OpenPool(ctx, testDatabaseURL())
	if err != nil {
		t.Fatalf("failed to connect to PostgreSQL (%s): %v", testDatabaseURL(), err)
	}

	st := store.New(pool)
	if err := st.Migrate(ctx); err != nil {
		pool.Close()
		t.Fatalf("failed to run initial migration: %v", err)
	}

	// Clean all tables and re-apply seed rows so every test starts deterministically.
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE provider_commentary, provider_snapshots, processed_deliveries, provider_matches, matches CASCADE`); err != nil {
		pool.Close()
		t.Fatalf("failed to truncate tables: %v", err)
	}
	if err := st.Migrate(ctx); err != nil {
		pool.Close()
		t.Fatalf("failed to re-seed database: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := api.NewHandler(st, primaryProvider, logger)
	srv := httptest.NewServer(h)

	t.Cleanup(func() {
		srv.Close()
		pool.Close()
	})

	return &testEnv{
		pool:    pool,
		store:   st,
		handler: h,
		server:  srv,
	}
}

func postPush(t *testing.T, baseURL string, event domain.PushEvent) (int, map[string]any) {
	t.Helper()
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal push event: %v", err)
	}
	resp, err := http.Post(baseURL+"/webhooks/provider-a", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post push webhook: %v", err)
	}
	defer resp.Body.Close()

	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func getJSON[T any](t *testing.T, url string) (int, T) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()

	var out T
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode GET %s response: %v", url, err)
	}
	return resp.StatusCode, out
}

func tsPtr(sec int) *time.Time {
	t := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC).Add(time.Duration(sec) * time.Second)
	return &t
}

func makeEvent(deliveryID string, seq int64, rev int, runs, wickets int, overs string, ball *domain.CommentaryItem) domain.PushEvent {
	return domain.PushEvent{
		Provider:        "provider-a",
		DeliveryID:      deliveryID,
		ProviderMatchID: "a-match-1001",
		Snapshot: &domain.Snapshot{
			Sequence:   seq,
			Revision:   rev,
			Status:     domain.StatusLive,
			Innings:    1,
			Runs:       runs,
			Wickets:    wickets,
			Overs:      overs,
			OccurredAt: tsPtr(int(seq * 10)),
		},
		Commentary: ball,
	}
}

// 1. Ordered ingestion + pre-snapshot state verification.
func TestOrderedIngestion(t *testing.T) {
	env := setupTestEnv(t, "provider-a")

	// Before first snapshot: match is scheduled and score is nil.
	code, detail := getJSON[domain.MatchDetail](t, env.server.URL+"/matches/match-1001")
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if detail.Status != domain.StatusScheduled || detail.Score != nil {
		t.Fatalf("expected scheduled with nil score, got %+v", detail)
	}

	code, scoreResp := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if code != http.StatusOK || scoreResp.Available {
		t.Fatalf("expected available=false before first snapshot, got code=%d resp=%+v", code, scoreResp)
	}

	d1 := makeEvent("d1", 1, 1, 4, 0, "0.4", &domain.CommentaryItem{
		BallID: "inn1-0.4", Sequence: 1, Revision: 1, Innings: 1, Over: 0, Ball: 4, Text: "four", OccurredAt: tsPtr(10),
	})
	d2 := makeEvent("d2", 2, 1, 4, 1, "0.5", &domain.CommentaryItem{
		BallID: "inn1-0.5", Sequence: 2, Revision: 1, Innings: 1, Over: 0, Ball: 5, Text: "out", OccurredAt: tsPtr(20),
	})

	if code, _ := postPush(t, env.server.URL, d1); code != http.StatusOK {
		t.Fatalf("d1 expected 200, got %d", code)
	}
	if code, _ := postPush(t, env.server.URL, d2); code != http.StatusOK {
		t.Fatalf("d2 expected 200, got %d", code)
	}

	code, score := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if code != http.StatusOK || !score.Available || *score.Runs != 4 || *score.Wickets != 1 || *score.Overs != "0.5" {
		t.Fatalf("unexpected score after d1+d2: code=%d score=%+v", code, score)
	}

	code, comm := getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if code != http.StatusOK || len(comm.Items) != 2 {
		t.Fatalf("expected 2 commentary items, got code=%d len=%d", code, len(comm.Items))
	}
	if comm.Items[0].BallID != "inn1-0.4" || comm.Items[1].BallID != "inn1-0.5" {
		t.Fatalf("unexpected commentary order: %+v", comm.Items)
	}
}

// 2. Duplicate push delivery leaves score and commentary completely unchanged.
func TestDuplicatePushDelivery(t *testing.T) {
	env := setupTestEnv(t, "provider-a")

	d1 := makeEvent("d1", 1, 1, 4, 0, "0.4", &domain.CommentaryItem{
		BallID: "inn1-0.4", Sequence: 1, Revision: 1, Innings: 1, Over: 0, Ball: 4, Text: "four", OccurredAt: tsPtr(10),
	})

	code, resp := postPush(t, env.server.URL, d1)
	if code != http.StatusOK || resp["duplicate"] != false {
		t.Fatalf("first d1 expected duplicate=false, got code=%d resp=%v", code, resp)
	}

	// Re-send exact same deliveryId, even with altered payload content: dedup must ignore it atomically.
	d1Mutated := makeEvent("d1", 99, 9, 999, 9, "99.9", &domain.CommentaryItem{
		BallID: "inn1-99.9", Sequence: 99, Revision: 1, Innings: 1, Over: 99, Ball: 9, Text: "should be ignored", OccurredAt: tsPtr(99),
	})
	code, resp = postPush(t, env.server.URL, d1Mutated)
	if code != http.StatusOK || resp["duplicate"] != true {
		t.Fatalf("duplicate d1 expected duplicate=true, got code=%d resp=%v", code, resp)
	}

	_, score := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if *score.Runs != 4 || *score.Sequence != 1 {
		t.Fatalf("score mutated by duplicate delivery: %+v", score)
	}

	_, comm := getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if len(comm.Items) != 1 || comm.Items[0].BallID != "inn1-0.4" {
		t.Fatalf("commentary mutated by duplicate delivery: %+v", comm.Items)
	}
}

// 3. Out-of-order snapshot + late ball insertion.
func TestOutOfOrderSnapshotAndLateBallInsertion(t *testing.T) {
	env := setupTestEnv(t, "provider-a")

	d1 := makeEvent("d1", 1, 1, 4, 0, "0.4", &domain.CommentaryItem{
		BallID: "inn1-0.4", Sequence: 1, Revision: 1, Innings: 1, Over: 0, Ball: 4, Text: "four",
	})
	d2 := makeEvent("d2", 2, 1, 4, 1, "0.5", &domain.CommentaryItem{
		BallID: "inn1-0.5", Sequence: 2, Revision: 1, Innings: 1, Over: 0, Ball: 5, Text: "out",
	})
	d4 := makeEvent("d4", 4, 1, 10, 1, "1.1", &domain.CommentaryItem{
		BallID: "inn1-1.1", Sequence: 4, Revision: 1, Innings: 1, Over: 1, Ball: 1, Text: "two runs",
	})
	d3 := makeEvent("d3", 3, 1, 8, 1, "1.0", &domain.CommentaryItem{
		BallID: "inn1-1.0", Sequence: 3, Revision: 1, Innings: 1, Over: 1, Ball: 0, Text: "four runs",
	})

	for _, ev := range []domain.PushEvent{d1, d2, d4, d3} {
		if code, _ := postPush(t, env.server.URL, ev); code != http.StatusOK {
			t.Fatalf("push %s failed with %d", ev.DeliveryID, code)
		}
	}

	// Snapshot must remain at (4, 1) -> 10/1 in 1.1, not regress to (3, 1) -> 8/1.
	_, score := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if *score.Runs != 10 || *score.Wickets != 1 || *score.Overs != "1.1" || *score.Sequence != 4 {
		t.Fatalf("score regressed on out-of-order d3: %+v", score)
	}

	// Commentary must insert seq=3 cleanly between seq=2 and seq=4.
	_, comm := getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if len(comm.Items) != 4 {
		t.Fatalf("expected 4 commentary items, got %d", len(comm.Items))
	}
	wantSeqs := []int64{1, 2, 3, 4}
	for i, want := range wantSeqs {
		if comm.Items[i].Sequence != want {
			t.Fatalf("item %d sequence = %d, want %d", i, comm.Items[i].Sequence, want)
		}
	}
}

// 4. Commentary correction & revision boundaries.
func TestCommentaryCorrectionAndRevisionBoundaries(t *testing.T) {
	env := setupTestEnv(t, "provider-a")

	// Initial ball seq=2 rev=1
	d2 := makeEvent("d2", 2, 1, 4, 1, "0.5", &domain.CommentaryItem{
		BallID: "inn1-0.5", Sequence: 2, Revision: 1, Innings: 1, Over: 0, Ball: 5, Text: "out",
	})
	// Correction rev=2
	d5 := domain.PushEvent{
		Provider: "provider-a", DeliveryID: "d5", ProviderMatchID: "a-match-1001",
		Commentary: &domain.CommentaryItem{
			BallID: "inn1-0.5", Sequence: 2, Revision: 2, Innings: 1, Over: 0, Ball: 5, Text: "out, review stays out",
		},
	}
	// Equal revision rev=2 (new deliveryId) -> ignored
	d5Equal := domain.PushEvent{
		Provider: "provider-a", DeliveryID: "d5-eq", ProviderMatchID: "a-match-1001",
		Commentary: &domain.CommentaryItem{
			BallID: "inn1-0.5", Sequence: 2, Revision: 2, Innings: 1, Over: 0, Ball: 5, Text: "equal rev should not overwrite",
		},
	}
	// Lower revision rev=1 (new deliveryId) -> ignored
	d5Lower := domain.PushEvent{
		Provider: "provider-a", DeliveryID: "d5-low", ProviderMatchID: "a-match-1001",
		Commentary: &domain.CommentaryItem{
			BallID: "inn1-0.5", Sequence: 2, Revision: 1, Innings: 1, Over: 0, Ball: 5, Text: "lower rev should not overwrite",
		},
	}

	for _, ev := range []domain.PushEvent{d2, d5, d5Equal, d5Lower} {
		if code, _ := postPush(t, env.server.URL, ev); code != http.StatusOK {
			t.Fatalf("push %s failed with %d", ev.DeliveryID, code)
		}
	}

	_, comm := getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if len(comm.Items) != 1 {
		t.Fatalf("expected 1 commentary row without duplication, got %d", len(comm.Items))
	}
	if comm.Items[0].Revision != 2 || comm.Items[0].Text != "out, review stays out" {
		t.Fatalf("unexpected commentary item after revision checks: %+v", comm.Items[0])
	}
}

// 5. Snapshot revision tie-breaker.
func TestSnapshotRevisionTieBreaker(t *testing.T) {
	env := setupTestEnv(t, "provider-a")

	d4 := makeEvent("d4", 4, 1, 10, 1, "1.1", nil)
	// Same (4, 1) with different deliveryId must NOT overwrite.
	d4DupTuple := makeEvent("d4-same-tuple", 4, 1, 99, 9, "1.1", nil)
	// Higher revision (4, 2) MUST overwrite (4, 1).
	d6 := makeEvent("d6", 4, 2, 11, 1, "1.1", nil)

	if code, _ := postPush(t, env.server.URL, d4); code != http.StatusOK {
		t.Fatalf("d4 failed: %d", code)
	}
	if code, _ := postPush(t, env.server.URL, d4DupTuple); code != http.StatusOK {
		t.Fatalf("d4DupTuple failed: %d", code)
	}

	_, score := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if *score.Runs != 10 || *score.Revision != 1 {
		t.Fatalf("same tuple (4,1) overwrote state: %+v", score)
	}

	if code, _ := postPush(t, env.server.URL, d6); code != http.StatusOK {
		t.Fatalf("d6 failed: %d", code)
	}

	_, score = getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if *score.Runs != 11 || *score.Sequence != 4 || *score.Revision != 2 {
		t.Fatalf("expected (4,2) with 11 runs, got %+v", score)
	}
}

type mockProviderB struct {
	mu   sync.Mutex
	step int
}

func (m *mockProviderB) setStep(step int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.step = step
}

func (m *mockProviderB) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /provider/matches/{id}/score", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		step := m.step
		m.mu.Unlock()

		if step == 4 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var payload domain.ProviderScorePayload
		switch step {
		case 0, 1:
			payload = domain.ProviderScorePayload{
				ProviderMatchID: "b-match-1001", Sequence: 10, Revision: 1, Status: domain.StatusLive,
				Innings: 1, Runs: 42, Wickets: 1, Overs: "5.2", AsOf: tsPtr(0),
			}
		case 2:
			payload = domain.ProviderScorePayload{
				ProviderMatchID: "b-match-1001", Sequence: 11, Revision: 1, Status: domain.StatusLive,
				Innings: 1, Runs: 46, Wickets: 1, Overs: "5.3", AsOf: tsPtr(10),
			}
		case 3:
			// Older sequence (9, 1) with newer asOf timestamp.
			payload = domain.ProviderScorePayload{
				ProviderMatchID: "b-match-1001", Sequence: 9, Revision: 1, Status: domain.StatusLive,
				Innings: 1, Runs: 41, Wickets: 1, Overs: "5.1", AsOf: tsPtr(999),
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	})
	mux.HandleFunc("GET /provider/matches/{id}/commentary", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		step := m.step
		m.mu.Unlock()

		if step == 4 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var payload domain.ProviderCommentaryPayload
		switch step {
		case 0, 1:
			payload = domain.ProviderCommentaryPayload{
				ProviderMatchID: "b-match-1001", AsOf: tsPtr(0),
				Items: []domain.CommentaryItem{
					{BallID: "b-1", Sequence: 10, Revision: 1, Innings: 1, Over: 5, Ball: 2, Text: "Single to mid-on", OccurredAt: tsPtr(0)},
				},
			}
		case 2:
			payload = domain.ProviderCommentaryPayload{
				ProviderMatchID: "b-match-1001", AsOf: tsPtr(10),
				Items: []domain.CommentaryItem{
					{BallID: "b-1", Sequence: 10, Revision: 2, Innings: 1, Over: 5, Ball: 2, Text: "Single to mid-on (corrected)", OccurredAt: tsPtr(0)},
					{BallID: "b-2", Sequence: 11, Revision: 1, Innings: 1, Over: 5, Ball: 3, Text: "FOUR!", OccurredAt: tsPtr(10)},
				},
			}
		case 3:
			payload = domain.ProviderCommentaryPayload{
				ProviderMatchID: "b-match-1001", AsOf: tsPtr(999),
				Items: []domain.CommentaryItem{
					{BallID: "b-1", Sequence: 10, Revision: 1, Innings: 1, Over: 5, Ball: 2, Text: "Stale text", OccurredAt: tsPtr(999)},
				},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(payload)
	})
	return mux
}

// 6, 7, 8: Repeated identical polls, stale poll with newer asOf, and HTTP 503 error resilience.
func TestProviderBPollingResilience(t *testing.T) {
	env := setupTestEnv(t, "provider-b")

	mockB := &mockProviderB{}
	bSrv := httptest.NewServer(mockB.handler())
	defer bSrv.Close()

	poller := ingest.NewPoller(env.store, bSrv.URL, 0, bSrv.Client(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx := context.Background()

	// Step 0 & Step 1: Repeated identical polls produce no duplicates.
	mockB.setStep(0)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll step 0 failed: %v", err)
	}
	mockB.setStep(1)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll step 1 failed: %v", err)
	}

	_, score := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	_, comm := getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if *score.Sequence != 10 || *score.Runs != 42 || len(comm.Items) != 1 {
		t.Fatalf("unexpected state after identical polls: score=%+v comm=%+v", score, comm)
	}

	// Step 2: Advance to (11, 1) and b-1 rev2 + b-2 rev1.
	mockB.setStep(2)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll step 2 failed: %v", err)
	}
	_, score = getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	_, comm = getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if *score.Sequence != 11 || *score.Runs != 46 || len(comm.Items) != 2 || comm.Items[0].Revision != 2 {
		t.Fatalf("unexpected state after step 2: score=%+v comm=%+v", score, comm)
	}

	// Step 3: Stale poll (9, 1) with newer asOf timestamp must leave (11, 1) intact.
	mockB.setStep(3)
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll step 3 failed: %v", err)
	}
	_, score = getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	_, comm = getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if *score.Sequence != 11 || *score.Runs != 46 || comm.Items[0].Text != "Single to mid-on (corrected)" {
		t.Fatalf("stale poll overwrote state: score=%+v comm=%+v", score, comm)
	}

	// Step 4: Provider B 503 returns error from PollOnce and leaves stored state intact & queryable.
	mockB.setStep(4)
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatalf("expected error on 503 response, got nil")
	}
	code, score := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if code != http.StatusOK || !score.Available || *score.Runs != 46 || *score.Sequence != 11 {
		t.Fatalf("503 corrupted stored score: code=%d score=%+v", code, score)
	}
	code, comm = getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if code != http.StatusOK || len(comm.Items) != 2 {
		t.Fatalf("503 corrupted stored commentary: code=%d comm=%+v", code, comm)
	}
}

// 9. Process restart persistence: instance #1 ingests and tears down; instance #2 reads persisted state.
func TestProcessRestartPersistence(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL integration test in -short mode")
	}

	ctx := context.Background()
	pool1, err := store.OpenPool(ctx, testDatabaseURL())
	if err != nil {
		t.Fatalf("open pool1: %v", err)
	}
	st1 := store.New(pool1)
	if err := st1.Migrate(ctx); err != nil {
		pool1.Close()
		t.Fatalf("migrate pool1: %v", err)
	}
	if _, err := pool1.Exec(ctx, `TRUNCATE TABLE provider_commentary, provider_snapshots, processed_deliveries, provider_matches, matches CASCADE`); err != nil {
		pool1.Close()
		t.Fatalf("truncate: %v", err)
	}
	if err := st1.Migrate(ctx); err != nil {
		pool1.Close()
		t.Fatalf("re-seed: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv1 := httptest.NewServer(api.NewHandler(st1, "provider-a", logger))

	ev := makeEvent("persist-1", 7, 2, 55, 2, "6.3", &domain.CommentaryItem{
		BallID: "inn1-6.3", Sequence: 7, Revision: 1, Innings: 1, Over: 6, Ball: 3, Text: "six over long-on", OccurredAt: tsPtr(70),
	})
	if code, _ := postPush(t, srv1.URL, ev); code != http.StatusOK {
		srv1.Close()
		pool1.Close()
		t.Fatalf("ingest on instance 1 failed: %d", code)
	}

	// Tear down instance #1 completely.
	srv1.Close()
	pool1.Close()

	// Spin up instance #2 against the same database.
	pool2, err := store.OpenPool(ctx, testDatabaseURL())
	if err != nil {
		t.Fatalf("open pool2: %v", err)
	}
	defer pool2.Close()

	st2 := store.New(pool2)
	srv2 := httptest.NewServer(api.NewHandler(st2, "provider-a", logger))
	defer srv2.Close()

	code, matchesResp := getJSON[struct {
		Matches []domain.MatchSummary `json:"matches"`
	}](t, srv2.URL+"/matches")
	if code != http.StatusOK || len(matchesResp.Matches) != 1 || matchesResp.Matches[0].Score == nil || matchesResp.Matches[0].Score.Runs != 55 {
		t.Fatalf("instance 2 /matches mismatch: code=%d resp=%+v", code, matchesResp)
	}

	code, score := getJSON[domain.ScoreResponse](t, srv2.URL+"/matches/match-1001/score")
	if code != http.StatusOK || !score.Available || *score.Runs != 55 || *score.Overs != "6.3" {
		t.Fatalf("instance 2 /score mismatch: code=%d resp=%+v", code, score)
	}

	code, comm := getJSON[domain.CommentaryResponse](t, srv2.URL+"/matches/match-1001/commentary")
	if code != http.StatusOK || len(comm.Items) != 1 || comm.Items[0].Text != "six over long-on" {
		t.Fatalf("instance 2 /commentary mismatch: code=%d resp=%+v", code, comm)
	}
}

// 10. Provider sequence isolation, validation errors, and unknown match IDs.
func TestProviderIsolationAndErrorResponses(t *testing.T) {
	env := setupTestEnv(t, "provider-a")
	ctx := context.Background()

	// Provider A at sequence=4.
	d4 := makeEvent("d4", 4, 1, 10, 1, "1.1", &domain.CommentaryItem{
		BallID: "inn1-1.1", Sequence: 4, Revision: 1, Innings: 1, Over: 1, Ball: 1, Text: "provider-a ball",
	})
	if code, _ := postPush(t, env.server.URL, d4); code != http.StatusOK {
		t.Fatalf("provider-a push failed: %d", code)
	}

	// Provider B ingests sequence=999; must NEVER override PRIMARY_PROVIDER=provider-a.
	err := env.store.IngestPollData(ctx, "provider-b", "b-match-1001", &domain.Snapshot{
		Sequence: 999, Revision: 5, Status: domain.StatusCompleted, Innings: 2, Runs: 250, Wickets: 8, Overs: "20.0",
	}, []domain.CommentaryItem{
		{BallID: "b-999", Sequence: 999, Revision: 1, Innings: 2, Over: 20, Ball: 0, Text: "provider-b final ball"},
	})
	if err != nil {
		t.Fatalf("provider-b ingest failed: %v", err)
	}

	_, score := getJSON[domain.ScoreResponse](t, env.server.URL+"/matches/match-1001/score")
	if *score.Sequence != 4 || *score.Runs != 10 || score.Status != domain.StatusLive {
		t.Fatalf("provider-b overrode primary provider-a: %+v", score)
	}
	_, comm := getJSON[domain.CommentaryResponse](t, env.server.URL+"/matches/match-1001/commentary")
	if len(comm.Items) != 1 || comm.Items[0].BallID != "inn1-1.1" {
		t.Fatalf("provider-b commentary leaked into primary provider-a view: %+v", comm)
	}

	// Unknown match ID returns 404 across read endpoints.
	for _, path := range []string{"/matches/unknown", "/matches/unknown/score", "/matches/unknown/commentary"} {
		resp, err := http.Get(env.server.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s expected 404, got %d", path, resp.StatusCode)
		}
	}

	// Unknown providerMatchId on webhook returns 404.
	unknownPush := domain.PushEvent{
		Provider: "provider-a", DeliveryID: "u1", ProviderMatchID: "a-match-does-not-exist",
		Snapshot: &domain.Snapshot{Sequence: 1, Revision: 1, Status: domain.StatusLive, Innings: 1, Runs: 0, Wickets: 0, Overs: "0.0"},
	}
	if code, _ := postPush(t, env.server.URL, unknownPush); code != http.StatusNotFound {
		t.Fatalf("unknown providerMatchId expected 404, got %d", code)
	}

	// Invalid status enum returns 400.
	badStatus := makeEvent("bad1", 5, 1, 12, 1, "1.2", nil)
	badStatus.Snapshot.Status = "invalid_status"
	if code, _ := postPush(t, env.server.URL, badStatus); code != http.StatusBadRequest {
		t.Fatalf("invalid status expected 400, got %d", code)
	}

	// Malformed JSON returns 400.
	resp, err := http.Post(env.server.URL+"/webhooks/provider-a", "application/json", bytes.NewBufferString(`{"provider":`))
	if err != nil {
		t.Fatalf("post malformed json: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed json expected 400, got %d", resp.StatusCode)
	}
}

// Verify health endpoint reports ok when DB is reachable.
func TestHealthEndpoint(t *testing.T) {
	env := setupTestEnv(t, "provider-a")
	code, out := getJSON[map[string]string](t, fmt.Sprintf("%s/health", env.server.URL))
	if code != http.StatusOK || out["status"] != "ok" {
		t.Fatalf("expected healthy 200, got code=%d out=%v", code, out)
	}
}
