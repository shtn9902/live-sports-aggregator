package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"live-sports-aggregator/internal/domain"
)

const ProviderBName = "provider-b"

// PollStore defines the persistence operations required by the Provider B poller.
type PollStore interface {
	ListProviderMatches(ctx context.Context, provider string) ([]domain.ProviderMatchMapping, error)
	IngestPollData(ctx context.Context, provider, providerMatchID string, snapshot *domain.Snapshot, items []domain.CommentaryItem) error
}

// Poller sequentially fetches score and commentary snapshots from Provider B.
type Poller struct {
	store    PollStore
	baseURL  string
	interval time.Duration
	client   *http.Client
	logger   *slog.Logger
}

// NewPoller creates a sequential poller for Provider B.
func NewPoller(
	store PollStore,
	baseURL string,
	interval time.Duration,
	client *http.Client,
	logger *slog.Logger,
) *Poller {
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Poller{
		store:    store,
		baseURL:  strings.TrimRight(baseURL, "/"),
		interval: interval,
		client:   client,
		logger:   logger,
	}
}

// Run executes sequential poll cycles until ctx is cancelled.
// When interval is 0, Run returns immediately so tests can drive PollOnce synchronously.
func (p *Poller) Run(ctx context.Context) {
	if p.interval <= 0 {
		return
	}

	if err := p.PollOnce(ctx); err != nil && ctx.Err() == nil {
		p.logger.Warn("provider-b poll cycle failed", "error", err)
	}

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.PollOnce(ctx); err != nil && ctx.Err() == nil {
				p.logger.Warn("provider-b poll cycle failed", "error", err)
			}
		}
	}
}

// PollOnce runs a single synchronous poll cycle across all mapped Provider B matches.
// If any HTTP request returns non-200 or fails validation, stored DB state for that match is untouched.
func (p *Poller) PollOnce(ctx context.Context) error {
	mappings, err := p.store.ListProviderMatches(ctx, ProviderBName)
	if err != nil {
		return fmt.Errorf("list provider-b matches: %w", err)
	}

	var errs []error
	for _, m := range mappings {
		if err := p.pollMatch(ctx, m.ProviderMatchID); err != nil {
			errs = append(errs, fmt.Errorf("match %s (%s): %w", m.MatchID, m.ProviderMatchID, err))
		}
	}
	return errors.Join(errs...)
}

func (p *Poller) pollMatch(ctx context.Context, providerMatchID string) error {
	escapedID := url.PathEscape(providerMatchID)

	var scorePayload domain.ProviderScorePayload
	if err := p.fetchJSON(ctx, fmt.Sprintf("%s/provider/matches/%s/score", p.baseURL, escapedID), &scorePayload); err != nil {
		return fmt.Errorf("fetch score: %w", err)
	}
	snap := scorePayload.ToSnapshot()
	if err := snap.Validate(); err != nil {
		return fmt.Errorf("validate score: %w", err)
	}

	var commPayload domain.ProviderCommentaryPayload
	if err := p.fetchJSON(ctx, fmt.Sprintf("%s/provider/matches/%s/commentary", p.baseURL, escapedID), &commPayload); err != nil {
		return fmt.Errorf("fetch commentary: %w", err)
	}
	for i, item := range commPayload.Items {
		if err := item.Validate(); err != nil {
			return fmt.Errorf("validate commentary item %d: %w", i, err)
		}
	}

	if err := p.store.IngestPollData(ctx, ProviderBName, providerMatchID, &snap, commPayload.Items); err != nil {
		return fmt.Errorf("persist poll data: %w", err)
	}
	return nil
}

func (p *Poller) fetchJSON(ctx context.Context, endpoint string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("http get %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d from %s", resp.StatusCode, endpoint)
	}

	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decode response from %s: %w", endpoint, err)
	}
	return nil
}
