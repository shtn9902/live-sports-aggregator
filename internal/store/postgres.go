package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"live-sports-aggregator/internal/domain"
	"live-sports-aggregator/migrations"
)

const (
	upsertSnapshotSQL = `
INSERT INTO provider_snapshots (
    provider, match_id, sequence, revision, status, innings, runs, wickets, overs, occurred_at, updated_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
ON CONFLICT (provider, match_id) DO UPDATE SET
    sequence    = EXCLUDED.sequence,
    revision    = EXCLUDED.revision,
    status      = EXCLUDED.status,
    innings     = EXCLUDED.innings,
    runs        = EXCLUDED.runs,
    wickets     = EXCLUDED.wickets,
    overs       = EXCLUDED.overs,
    occurred_at = EXCLUDED.occurred_at,
    updated_at  = NOW()
WHERE (EXCLUDED.sequence, EXCLUDED.revision) > (provider_snapshots.sequence, provider_snapshots.revision);`

	upsertCommentarySQL = `
INSERT INTO provider_commentary (
    provider, match_id, ball_id, sequence, revision, innings, over_num, ball_num, text, occurred_at, updated_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
ON CONFLICT (provider, match_id, ball_id) DO UPDATE SET
    sequence    = EXCLUDED.sequence,
    revision    = EXCLUDED.revision,
    innings     = EXCLUDED.innings,
    over_num    = EXCLUDED.over_num,
    ball_num    = EXCLUDED.ball_num,
    text        = EXCLUDED.text,
    occurred_at = EXCLUDED.occurred_at,
    updated_at  = NOW()
WHERE EXCLUDED.revision > provider_commentary.revision;`
)

// Store encapsulates transactional PostgreSQL persistence and read queries.
type Store struct {
	pool *pgxpool.Pool
}

// New creates a Store backed by the provided pgx connection pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// OpenPool connects to PostgreSQL and verifies connectivity.
func OpenPool(ctx context.Context, databaseURL string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return pool, nil
}

// Migrate applies the embedded idempotent schema and seed migration.
func (s *Store) Migrate(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, migrations.InitSQL); err != nil {
		return fmt.Errorf("apply initial migration: %w", err)
	}
	return nil
}

// Ping checks database liveness.
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// IngestPushEvent atomically deduplicates a push delivery and applies monotonic
// snapshot and commentary revision upserts inside a single transaction.
func (s *Store) IngestPushEvent(ctx context.Context, event domain.PushEvent) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("begin push tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	matchID, err := resolveProviderMatch(ctx, tx, event.Provider, event.ProviderMatchID)
	if err != nil {
		return false, err
	}

	tag, err := tx.Exec(ctx,
		`INSERT INTO processed_deliveries (provider, delivery_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		event.Provider, event.DeliveryID,
	)
	if err != nil {
		return false, fmt.Errorf("insert processed delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("commit duplicate delivery tx: %w", err)
		}
		return true, nil
	}

	if event.Snapshot != nil {
		if err := upsertSnapshot(ctx, tx, event.Provider, matchID, *event.Snapshot); err != nil {
			return false, err
		}
	}

	if event.Commentary != nil {
		if err := upsertCommentary(ctx, tx, event.Provider, matchID, *event.Commentary); err != nil {
			return false, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit push tx: %w", err)
	}
	return false, nil
}

// IngestPollData atomically applies a polled snapshot and commentary items
// for a provider match using monotonic sequence/revision guards.
func (s *Store) IngestPollData(
	ctx context.Context,
	provider string,
	providerMatchID string,
	snapshot *domain.Snapshot,
	items []domain.CommentaryItem,
) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin poll tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	matchID, err := resolveProviderMatch(ctx, tx, provider, providerMatchID)
	if err != nil {
		return err
	}

	if snapshot != nil {
		if err := upsertSnapshot(ctx, tx, provider, matchID, *snapshot); err != nil {
			return err
		}
	}

	for _, item := range items {
		if err := upsertCommentary(ctx, tx, provider, matchID, item); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit poll tx: %w", err)
	}
	return nil
}

// ListProviderMatches returns all mapped matches for the given provider.
func (s *Store) ListProviderMatches(ctx context.Context, provider string) ([]domain.ProviderMatchMapping, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT provider, provider_match_id, match_id
		FROM provider_matches
		WHERE provider = $1
		ORDER BY match_id ASC, provider_match_id ASC
	`, provider)
	if err != nil {
		return nil, fmt.Errorf("list provider matches: %w", err)
	}
	defer rows.Close()

	mappings := make([]domain.ProviderMatchMapping, 0)
	for rows.Next() {
		var m domain.ProviderMatchMapping
		if err := rows.Scan(&m.Provider, &m.ProviderMatchID, &m.MatchID); err != nil {
			return nil, fmt.Errorf("scan provider match: %w", err)
		}
		mappings = append(mappings, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate provider matches: %w", err)
	}
	return mappings, nil
}

// ListMatches returns all canonical matches joined with the primary provider's latest snapshot.
func (s *Store) ListMatches(ctx context.Context, primaryProvider string) ([]domain.MatchSummary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT
			m.id,
			COALESCE(s.status, m.default_status) AS status,
			s.innings,
			s.runs,
			s.wickets,
			s.overs,
			s.sequence,
			s.revision,
			s.occurred_at
		FROM matches m
		LEFT JOIN provider_snapshots s
			ON s.match_id = m.id AND s.provider = $1
		ORDER BY m.created_at ASC, m.id ASC
	`, primaryProvider)
	if err != nil {
		return nil, fmt.Errorf("list matches: %w", err)
	}
	defer rows.Close()

	summaries := make([]domain.MatchSummary, 0)
	for rows.Next() {
		summary, err := scanMatchSummary(rows)
		if err != nil {
			return nil, err
		}
		summaries = append(summaries, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate matches: %w", err)
	}
	return summaries, nil
}

// GetMatch returns match status and nullable score from the primary provider.
func (s *Store) GetMatch(ctx context.Context, matchID, primaryProvider string) (domain.MatchDetail, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT
			m.id,
			COALESCE(s.status, m.default_status) AS status,
			s.innings,
			s.runs,
			s.wickets,
			s.overs,
			s.sequence,
			s.revision,
			s.occurred_at
		FROM matches m
		LEFT JOIN provider_snapshots s
			ON s.match_id = m.id AND s.provider = $1
		WHERE m.id = $2
	`, primaryProvider, matchID)

	summary, err := scanMatchSummary(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.MatchDetail{}, domain.ErrMatchNotFound
		}
		return domain.MatchDetail{}, err
	}

	return domain.MatchDetail{
		MatchID:  summary.MatchID,
		Provider: primaryProvider,
		Status:   summary.Status,
		Score:    summary.Score,
	}, nil
}

// GetMatchScore returns the current primary-provider score or a documented unavailable response
// when the match exists but no snapshot has arrived yet.
func (s *Store) GetMatchScore(ctx context.Context, matchID, primaryProvider string) (domain.ScoreResponse, error) {
	detail, err := s.GetMatch(ctx, matchID, primaryProvider)
	if err != nil {
		return domain.ScoreResponse{}, err
	}

	resp := domain.ScoreResponse{
		MatchID:  detail.MatchID,
		Provider: primaryProvider,
		Status:   detail.Status,
	}
	if detail.Score != nil {
		resp.Available = true
		resp.Innings = &detail.Score.Innings
		resp.Runs = &detail.Score.Runs
		resp.Wickets = &detail.Score.Wickets
		resp.Overs = &detail.Score.Overs
		resp.Sequence = &detail.Score.Sequence
		resp.Revision = &detail.Score.Revision
		resp.OccurredAt = detail.Score.OccurredAt
	}
	return resp, nil
}

// GetMatchCommentary returns ordered commentary items from the primary provider.
func (s *Store) GetMatchCommentary(ctx context.Context, matchID, primaryProvider string) (domain.CommentaryResponse, error) {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM matches WHERE id = $1)`, matchID).Scan(&exists); err != nil {
		return domain.CommentaryResponse{}, fmt.Errorf("check match exists: %w", err)
	}
	if !exists {
		return domain.CommentaryResponse{}, domain.ErrMatchNotFound
	}

	rows, err := s.pool.Query(ctx, `
		SELECT ball_id, sequence, revision, innings, over_num, ball_num, text, occurred_at
		FROM provider_commentary
		WHERE match_id = $1 AND provider = $2
		ORDER BY sequence ASC, ball_id ASC
	`, matchID, primaryProvider)
	if err != nil {
		return domain.CommentaryResponse{}, fmt.Errorf("query commentary: %w", err)
	}
	defer rows.Close()

	items := make([]domain.CommentaryItem, 0)
	for rows.Next() {
		var item domain.CommentaryItem
		if err := rows.Scan(
			&item.BallID,
			&item.Sequence,
			&item.Revision,
			&item.Innings,
			&item.Over,
			&item.Ball,
			&item.Text,
			&item.OccurredAt,
		); err != nil {
			return domain.CommentaryResponse{}, fmt.Errorf("scan commentary item: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return domain.CommentaryResponse{}, fmt.Errorf("iterate commentary: %w", err)
	}

	return domain.CommentaryResponse{
		MatchID:  matchID,
		Provider: primaryProvider,
		Items:    items,
	}, nil
}

func resolveProviderMatch(ctx context.Context, tx pgx.Tx, provider, providerMatchID string) (string, error) {
	var matchID string
	err := tx.QueryRow(ctx,
		`SELECT match_id FROM provider_matches WHERE provider = $1 AND provider_match_id = $2`,
		provider, providerMatchID,
	).Scan(&matchID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", domain.ErrUnknownProviderMatch
		}
		return "", fmt.Errorf("resolve provider match: %w", err)
	}
	return matchID, nil
}

func upsertSnapshot(ctx context.Context, tx pgx.Tx, provider, matchID string, snap domain.Snapshot) error {
	_, err := tx.Exec(ctx, upsertSnapshotSQL,
		provider,
		matchID,
		snap.Sequence,
		snap.Revision,
		snap.Status,
		snap.Innings,
		snap.Runs,
		snap.Wickets,
		snap.Overs,
		snap.OccurredAt,
	)
	if err != nil {
		return fmt.Errorf("upsert snapshot: %w", err)
	}
	return nil
}

func upsertCommentary(ctx context.Context, tx pgx.Tx, provider, matchID string, item domain.CommentaryItem) error {
	_, err := tx.Exec(ctx, upsertCommentarySQL,
		provider,
		matchID,
		item.BallID,
		item.Sequence,
		item.Revision,
		item.Innings,
		item.Over,
		item.Ball,
		item.Text,
		item.OccurredAt,
	)
	if err != nil {
		return fmt.Errorf("upsert commentary: %w", err)
	}
	return nil
}

func scanMatchSummary(row pgx.Row) (domain.MatchSummary, error) {
	var (
		matchID    string
		status     string
		innings    *int
		runs       *int
		wickets    *int
		overs      *string
		sequence   *int64
		revision   *int
		occurredAt *time.Time
	)

	if err := row.Scan(
		&matchID,
		&status,
		&innings,
		&runs,
		&wickets,
		&overs,
		&sequence,
		&revision,
		&occurredAt,
	); err != nil {
		return domain.MatchSummary{}, err
	}

	summary := domain.MatchSummary{
		MatchID: matchID,
		Status:  status,
	}
	if innings != nil && runs != nil && wickets != nil && overs != nil && sequence != nil && revision != nil {
		summary.Score = &domain.Score{
			Innings:    *innings,
			Runs:       *runs,
			Wickets:    *wickets,
			Overs:      *overs,
			Sequence:   *sequence,
			Revision:   *revision,
			OccurredAt: occurredAt,
		}
	}
	return summary, nil
}
