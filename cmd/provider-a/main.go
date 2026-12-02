package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"live-sports-aggregator/internal/domain"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	defaultWebhook := os.Getenv("WEBHOOK_URL")
	if defaultWebhook == "" {
		defaultWebhook = "http://localhost:8080/webhooks/provider-a"
	}

	webhookURL := flag.String("webhook-url", defaultWebhook, "Aggregator webhook endpoint for Provider A")
	scenario := flag.String("scenario", "full", "Deterministic scenario to run: full | ordered | duplicate | out-of-order")
	flag.Parse()

	events, err := buildScenario(*scenario)
	if err != nil {
		logger.Error("invalid scenario", "scenario", *scenario, "error", err)
		os.Exit(1)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	logger.Info("starting deterministic provider-a push scenario",
		"scenario", *scenario,
		"webhook_url", *webhookURL,
		"event_count", len(events),
	)

	for i, event := range events {
		if err := sendEvent(client, *webhookURL, event, logger, i+1); err != nil {
			logger.Error("delivery failed", "step", i+1, "delivery_id", event.DeliveryID, "error", err)
			os.Exit(1)
		}
	}

	logger.Info("provider-a scenario completed", "scenario", *scenario)
}

func sendEvent(client *http.Client, webhookURL string, event domain.PushEvent, logger *slog.Logger, step int) error {
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	resp, err := client.Post(webhookURL, "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("post webhook: %w", err)
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(respBytes))
	}

	var seq int64
	var rev int
	if event.Snapshot != nil {
		seq = event.Snapshot.Sequence
		rev = event.Snapshot.Revision
	} else if event.Commentary != nil {
		seq = event.Commentary.Sequence
		rev = event.Commentary.Revision
	}

	logger.Info("delivered event",
		"step", step,
		"delivery_id", event.DeliveryID,
		"sequence", seq,
		"revision", rev,
		"response", string(bytes.TrimSpace(respBytes)),
	)
	return nil
}

func buildScenario(name string) ([]domain.PushEvent, error) {
	base := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	ts := func(sec int) *time.Time {
		t := base.Add(time.Duration(sec) * time.Second)
		return &t
	}

	d1 := domain.PushEvent{
		Provider:        "provider-a",
		DeliveryID:      "d1",
		ProviderMatchID: "a-match-1001",
		Snapshot: &domain.Snapshot{
			Sequence:   1,
			Revision:   1,
			Status:     domain.StatusLive,
			Innings:    1,
			Runs:       4,
			Wickets:    0,
			Overs:      "0.4",
			OccurredAt: ts(10),
		},
		Commentary: &domain.CommentaryItem{
			BallID:     "inn1-0.4",
			Sequence:   1,
			Revision:   1,
			Innings:    1,
			Over:       0,
			Ball:       4,
			Text:       "four",
			OccurredAt: ts(10),
		},
	}

	d2 := domain.PushEvent{
		Provider:        "provider-a",
		DeliveryID:      "d2",
		ProviderMatchID: "a-match-1001",
		Snapshot: &domain.Snapshot{
			Sequence:   2,
			Revision:   1,
			Status:     domain.StatusLive,
			Innings:    1,
			Runs:       4,
			Wickets:    1,
			Overs:      "0.5",
			OccurredAt: ts(20),
		},
		Commentary: &domain.CommentaryItem{
			BallID:     "inn1-0.5",
			Sequence:   2,
			Revision:   1,
			Innings:    1,
			Over:       0,
			Ball:       5,
			Text:       "out",
			OccurredAt: ts(20),
		},
	}

	d3 := domain.PushEvent{
		Provider:        "provider-a",
		DeliveryID:      "d3",
		ProviderMatchID: "a-match-1001",
		Snapshot: &domain.Snapshot{
			Sequence:   3,
			Revision:   1,
			Status:     domain.StatusLive,
			Innings:    1,
			Runs:       8,
			Wickets:    1,
			Overs:      "1.0",
			OccurredAt: ts(30),
		},
		Commentary: &domain.CommentaryItem{
			BallID:     "inn1-1.0",
			Sequence:   3,
			Revision:   1,
			Innings:    1,
			Over:       1,
			Ball:       0,
			Text:       "driven down the ground for four",
			OccurredAt: ts(30),
		},
	}

	d4 := domain.PushEvent{
		Provider:        "provider-a",
		DeliveryID:      "d4",
		ProviderMatchID: "a-match-1001",
		Snapshot: &domain.Snapshot{
			Sequence:   4,
			Revision:   1,
			Status:     domain.StatusLive,
			Innings:    1,
			Runs:       10,
			Wickets:    1,
			Overs:      "1.1",
			OccurredAt: ts(40),
		},
		Commentary: &domain.CommentaryItem{
			BallID:     "inn1-1.1",
			Sequence:   4,
			Revision:   1,
			Innings:    1,
			Over:       1,
			Ball:       1,
			Text:       "pushed into the gap for two",
			OccurredAt: ts(40),
		},
	}

	d5 := domain.PushEvent{
		Provider:        "provider-a",
		DeliveryID:      "d5",
		ProviderMatchID: "a-match-1001",
		Snapshot: &domain.Snapshot{
			Sequence:   4,
			Revision:   1,
			Status:     domain.StatusLive,
			Innings:    1,
			Runs:       10,
			Wickets:    1,
			Overs:      "1.1",
			OccurredAt: ts(40),
		},
		Commentary: &domain.CommentaryItem{
			BallID:     "inn1-0.5",
			Sequence:   2,
			Revision:   2,
			Innings:    1,
			Over:       0,
			Ball:       5,
			Text:       "out, review stays out",
			OccurredAt: ts(45),
		},
	}

	d6 := domain.PushEvent{
		Provider:        "provider-a",
		DeliveryID:      "d6",
		ProviderMatchID: "a-match-1001",
		Snapshot: &domain.Snapshot{
			Sequence:   4,
			Revision:   2,
			Status:     domain.StatusLive,
			Innings:    1,
			Runs:       11,
			Wickets:    1,
			Overs:      "1.1",
			OccurredAt: ts(50),
		},
	}

	switch name {
	case "full":
		// Covers ordered, duplicate retry (d2), out-of-order (d4 before d3),
		// commentary revision correction (d5), and snapshot revision tie-break (d6).
		return []domain.PushEvent{d1, d2, d2, d4, d3, d5, d6}, nil
	case "ordered":
		return []domain.PushEvent{d1, d2, d3, d4}, nil
	case "duplicate":
		return []domain.PushEvent{d1, d1}, nil
	case "out-of-order":
		return []domain.PushEvent{d1, d2, d4, d3}, nil
	default:
		return nil, fmt.Errorf("unknown scenario %q", name)
	}
}
