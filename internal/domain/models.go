package domain

import (
	"errors"
	"fmt"
	"time"
)

// Sentinel domain errors mapped to HTTP status codes by the API layer.
var (
	ErrMatchNotFound        = errors.New("match not found")
	ErrUnknownProviderMatch = errors.New("unknown provider match")
	ErrInvalidPayload       = errors.New("invalid payload")
)

// Valid match lifecycle statuses.
const (
	StatusScheduled    = "scheduled"
	StatusLive         = "live"
	StatusInningsBreak = "innings_break"
	StatusCompleted    = "completed"
	StatusAbandoned    = "abandoned"
)

var validStatuses = map[string]struct{}{
	StatusScheduled:    {},
	StatusLive:         {},
	StatusInningsBreak: {},
	StatusCompleted:    {},
	StatusAbandoned:    {},
}

// IsValidStatus reports whether status is a supported match lifecycle state.
func IsValidStatus(status string) bool {
	_, ok := validStatuses[status]
	return ok
}

// Snapshot represents a point-in-time match score and status update from a provider.
// Overs is stored verbatim as an opaque string without computation or validation.
type Snapshot struct {
	Sequence   int64      `json:"sequence"`
	Revision   int        `json:"revision"`
	Status     string     `json:"status"`
	Innings    int        `json:"innings"`
	Runs       int        `json:"runs"`
	Wickets    int        `json:"wickets"`
	Overs      string     `json:"overs"`
	OccurredAt *time.Time `json:"occurredAt,omitempty"`
}

// Validate checks required snapshot fields and status enum.
func (s Snapshot) Validate() error {
	if s.Sequence < 0 {
		return fmt.Errorf("%w: snapshot sequence must be >= 0", ErrInvalidPayload)
	}
	if s.Revision < 1 {
		return fmt.Errorf("%w: snapshot revision must be >= 1", ErrInvalidPayload)
	}
	if !IsValidStatus(s.Status) {
		return fmt.Errorf("%w: invalid status %q", ErrInvalidPayload, s.Status)
	}
	if s.Innings < 0 || s.Runs < 0 || s.Wickets < 0 {
		return fmt.Errorf("%w: innings, runs, and wickets must be >= 0", ErrInvalidPayload)
	}
	if s.Overs == "" {
		return fmt.Errorf("%w: overs is required", ErrInvalidPayload)
	}
	return nil
}

// CommentaryItem represents a single ball-by-ball commentary entry from a provider.
type CommentaryItem struct {
	BallID     string     `json:"ballId"`
	Sequence   int64      `json:"sequence"`
	Revision   int        `json:"revision"`
	Innings    int        `json:"innings"`
	Over       int        `json:"over"`
	Ball       int        `json:"ball"`
	Text       string     `json:"text"`
	OccurredAt *time.Time `json:"occurredAt,omitempty"`
}

// Validate checks required commentary item fields.
func (c CommentaryItem) Validate() error {
	if c.BallID == "" {
		return fmt.Errorf("%w: commentary ballId is required", ErrInvalidPayload)
	}
	if c.Sequence < 0 {
		return fmt.Errorf("%w: commentary sequence must be >= 0", ErrInvalidPayload)
	}
	if c.Revision < 1 {
		return fmt.Errorf("%w: commentary revision must be >= 1", ErrInvalidPayload)
	}
	if c.Innings < 0 || c.Over < 0 || c.Ball < 0 {
		return fmt.Errorf("%w: innings, over, and ball must be >= 0", ErrInvalidPayload)
	}
	if c.Text == "" {
		return fmt.Errorf("%w: commentary text is required", ErrInvalidPayload)
	}
	return nil
}

// PushEvent is the normalized webhook payload pushed by Provider A.
type PushEvent struct {
	Provider        string          `json:"provider"`
	DeliveryID      string          `json:"deliveryId"`
	ProviderMatchID string          `json:"providerMatchId"`
	Snapshot        *Snapshot       `json:"snapshot,omitempty"`
	Commentary      *CommentaryItem `json:"commentary,omitempty"`
}

// Validate checks required push event fields and nested snapshot/commentary.
func (e PushEvent) Validate() error {
	if e.Provider == "" {
		return fmt.Errorf("%w: provider is required", ErrInvalidPayload)
	}
	if e.DeliveryID == "" {
		return fmt.Errorf("%w: deliveryId is required", ErrInvalidPayload)
	}
	if e.ProviderMatchID == "" {
		return fmt.Errorf("%w: providerMatchId is required", ErrInvalidPayload)
	}
	if e.Snapshot == nil && e.Commentary == nil {
		return fmt.Errorf("%w: at least one of snapshot or commentary is required", ErrInvalidPayload)
	}
	if e.Snapshot != nil {
		if err := e.Snapshot.Validate(); err != nil {
			return err
		}
	}
	if e.Commentary != nil {
		if err := e.Commentary.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// ProviderMatchMapping represents a configured provider-to-canonical match mapping.
type ProviderMatchMapping struct {
	Provider        string
	ProviderMatchID string
	MatchID         string
}

// Score is the client-facing score view attached to match responses once a snapshot arrives.
type Score struct {
	Innings    int        `json:"innings"`
	Runs       int        `json:"runs"`
	Wickets    int        `json:"wickets"`
	Overs      string     `json:"overs"`
	Sequence   int64      `json:"sequence"`
	Revision   int        `json:"revision"`
	OccurredAt *time.Time `json:"occurredAt,omitempty"`
}

// MatchSummary is returned by GET /matches.
// Score is nil until the primary provider delivers the first snapshot.
type MatchSummary struct {
	MatchID string `json:"matchId"`
	Status  string `json:"status"`
	Score   *Score `json:"score"`
}

// MatchDetail is returned by GET /matches/{id}.
// Score is nil until the primary provider delivers the first snapshot.
type MatchDetail struct {
	MatchID  string `json:"matchId"`
	Provider string `json:"provider"`
	Status   string `json:"status"`
	Score    *Score `json:"score"`
}

// ScoreResponse is returned by GET /matches/{id}/score.
// Available is false when the match exists but no snapshot has arrived from the primary provider yet.
type ScoreResponse struct {
	MatchID    string     `json:"matchId"`
	Provider   string     `json:"provider"`
	Status     string     `json:"status"`
	Available  bool       `json:"available"`
	Innings    *int       `json:"innings,omitempty"`
	Runs       *int       `json:"runs,omitempty"`
	Wickets    *int       `json:"wickets,omitempty"`
	Overs      *string    `json:"overs,omitempty"`
	Sequence   *int64     `json:"sequence,omitempty"`
	Revision   *int       `json:"revision,omitempty"`
	OccurredAt *time.Time `json:"occurredAt,omitempty"`
}

// CommentaryResponse is returned by GET /matches/{id}/commentary.
type CommentaryResponse struct {
	MatchID  string           `json:"matchId"`
	Provider string           `json:"provider"`
	Items    []CommentaryItem `json:"items"`
}

// ProviderScorePayload models Provider B's score polling response.
type ProviderScorePayload struct {
	ProviderMatchID string     `json:"providerMatchId"`
	Sequence        int64      `json:"sequence"`
	Revision        int        `json:"revision"`
	Status          string     `json:"status"`
	Innings         int        `json:"innings"`
	Runs            int        `json:"runs"`
	Wickets         int        `json:"wickets"`
	Overs           string     `json:"overs"`
	AsOf            *time.Time `json:"asOf,omitempty"`
	OccurredAt      *time.Time `json:"occurredAt,omitempty"`
}

// ToSnapshot converts a ProviderScorePayload into a normalized Snapshot.
// Note: asOf/occurredAt is informational metadata only; ordering relies strictly on (sequence, revision).
func (p ProviderScorePayload) ToSnapshot() Snapshot {
	ts := p.OccurredAt
	if ts == nil {
		ts = p.AsOf
	}
	return Snapshot{
		Sequence:   p.Sequence,
		Revision:   p.Revision,
		Status:     p.Status,
		Innings:    p.Innings,
		Runs:       p.Runs,
		Wickets:    p.Wickets,
		Overs:      p.Overs,
		OccurredAt: ts,
	}
}

// ProviderCommentaryPayload models Provider B's commentary polling response.
type ProviderCommentaryPayload struct {
	ProviderMatchID string           `json:"providerMatchId"`
	AsOf            *time.Time       `json:"asOf,omitempty"`
	Items           []CommentaryItem `json:"items"`
}
