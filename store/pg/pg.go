// Package pg — implementacja store.Store na PostgreSQL (Neon) z pgx.
package pg

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/navig/navig-telemetry/internal/ingest"
	"github.com/navig/navig-telemetry/internal/store"
)

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct {
	pool *pgxpool.Pool
}

// Open — dla Neona użyj connection stringa z poolerem (-pooler w hoście).
func Open(ctx context.Context, url string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 10
	cfg.MaxConnIdleTime = 5 * time.Minute
	// Pooler Neona (PgBouncer, tryb transaction) nie obsługuje prepared statements.
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping bazy: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) Migrate(ctx context.Context) error {
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		return err
	}
	for _, e := range entries {
		sql, err := migrations.ReadFile("migrations/" + e.Name())
		if err != nil {
			return err
		}
		if _, err := s.pool.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("migracja %s: %w", e.Name(), err)
		}
	}
	return nil
}

// Cała partia jednym zapytaniem: kolumny jako tablice + unnest.
const insertSQL = `
INSERT INTO telemetry.events
  (id, org_id, user_id, session_id, simulator, scenario, step, type, tool, action,
   error_code, correct, duration_ms, ts, received_at, meta)
SELECT u.id, u.org_id, u.user_id, u.session_id, u.simulator,
       NULLIF(u.scenario, ''), NULLIF(u.step, ''), u.type, NULLIF(u.tool, ''), NULLIF(u.action, ''),
       NULLIF(u.error_code, ''), u.correct, u.duration_ms, u.ts, u.received_at,
       NULLIF(u.meta, '')::jsonb
FROM unnest(
  $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[],
  $9::text[], $10::text[], $11::text[], $12::boolean[], $13::bigint[], $14::timestamptz[],
  $15::timestamptz[], $16::text[]
) AS u(id, org_id, user_id, session_id, simulator, scenario, step, type, tool, action,
       error_code, correct, duration_ms, ts, received_at, meta)
ON CONFLICT (id) DO NOTHING`

func (s *Store) InsertEvents(ctx context.Context, evs []ingest.Event) error {
	n := len(evs)
	var (
		ids, orgs, users, sessions, sims = make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		scenarios, steps, types, tools   = make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		actions, codes, metas            = make([]string, n), make([]string, n), make([]string, n)
		corrects                         = make([]*bool, n)
		durations                        = make([]*int64, n)
		tss, recv                        = make([]time.Time, n), make([]time.Time, n)
	)
	for i, e := range evs {
		ids[i], orgs[i], users[i], sessions[i], sims[i] = e.ID, e.OrgID, e.UserID, e.SessionID, e.Simulator
		scenarios[i], steps[i], types[i], tools[i] = e.Scenario, e.Step, string(e.Type), e.Tool
		actions[i], codes[i], metas[i] = e.Action, e.ErrorCode, string(e.Meta)
		corrects[i], durations[i] = e.Correct, e.DurationMs
		tss[i], recv[i] = e.Timestamp, e.ReceivedAt
	}
	_, err := s.pool.Exec(ctx, insertSQL, ids, orgs, users, sessions, sims, scenarios, steps, types,
		tools, actions, codes, corrects, durations, tss, recv, metas)
	return err
}

const heatmapSQL = `
SELECT user_id, step,
       count(*) FILTER (WHERE type = 'step_start')    AS attempts,
       count(*) FILTER (WHERE type = 'step_complete') AS completions,
       count(*) FILTER (WHERE type = 'error')         AS errors,
       count(*) FILTER (WHERE type = 'hint')          AS hints,
       COALESCE(avg(duration_ms) FILTER (WHERE type = 'step_complete'), 0)::bigint AS avg_ms
FROM telemetry.events
WHERE org_id = $1 AND simulator = $2 AND ts >= $3 AND ts < $4 AND step IS NOT NULL
GROUP BY user_id, step
ORDER BY user_id, step`

func (s *Store) Heatmap(ctx context.Context, orgID, sim string, r store.Range) ([]store.HeatmapCell, error) {
	rows, err := s.pool.Query(ctx, heatmapSQL, orgID, sim, r.From, r.To)
	if err != nil {
		return nil, err
	}
	out := make([]store.HeatmapCell, 0)
	for rows.Next() {
		var c store.HeatmapCell
		if err := rows.Scan(&c.UserID, &c.Step, &c.Attempts, &c.Completions, &c.Errors, &c.Hints, &c.AvgMs); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

const errorsSQL = `
SELECT step, error_code, count(*) AS n, count(DISTINCT user_id) AS learners
FROM telemetry.events
WHERE org_id = $1 AND simulator = $2 AND type = 'error' AND ts >= $3 AND ts < $4
GROUP BY step, error_code
ORDER BY n DESC, step
LIMIT $5`

func (s *Store) TopErrors(ctx context.Context, orgID, sim string, r store.Range, limit int) ([]store.ErrorStat, error) {
	rows, err := s.pool.Query(ctx, errorsSQL, orgID, sim, r.From, r.To, limit)
	if err != nil {
		return nil, err
	}
	out := make([]store.ErrorStat, 0)
	for rows.Next() {
		var e store.ErrorStat
		if err := rows.Scan(&e.Step, &e.ErrorCode, &e.Count, &e.Learners); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

const overviewSQL = `
SELECT simulator,
       count(DISTINCT user_id)                                                    AS learners,
       count(DISTINCT session_id)                                                 AS sessions,
       count(DISTINCT session_id) FILTER (WHERE type = 'session_end')             AS finished,
       count(DISTINCT session_id) FILTER (WHERE type = 'session_end' AND correct) AS passed,
       count(*) FILTER (WHERE type = 'error')                                     AS errors,
       count(DISTINCT user_id) FILTER (WHERE received_at >= now() - interval '5 minutes') AS active
FROM telemetry.events
WHERE org_id = $1 AND ts >= $2 AND ts < $3
GROUP BY simulator
ORDER BY simulator`

func (s *Store) Overview(ctx context.Context, orgID string, r store.Range) ([]store.SimulatorOverview, error) {
	rows, err := s.pool.Query(ctx, overviewSQL, orgID, r.From, r.To)
	if err != nil {
		return nil, err
	}
	out := make([]store.SimulatorOverview, 0)
	for rows.Next() {
		var o store.SimulatorOverview
		if err := rows.Scan(&o.Simulator, &o.Learners, &o.Sessions, &o.SessionsFinished, &o.SessionsPassed, &o.Errors, &o.ActiveLast5Min); err != nil {
			rows.Close()
			return nil, err
		}
		if o.SessionsFinished > 0 {
			o.PassRate = float64(o.SessionsPassed) / float64(o.SessionsFinished)
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

const learnerSQL = `
SELECT id::text, session_id, simulator, COALESCE(scenario, ''), COALESCE(step, ''), type,
       COALESCE(tool, ''), COALESCE(action, ''), COALESCE(error_code, ''), correct, duration_ms,
       ts, received_at, COALESCE(meta::text, ''), user_id, org_id
FROM telemetry.events
WHERE org_id = $1 AND user_id = $2 AND ($3 = '' OR simulator = $3) AND ts >= $4 AND ts < $5
ORDER BY ts DESC
LIMIT $6`

func (s *Store) LearnerEvents(ctx context.Context, orgID, userID, sim string, r store.Range, limit int) ([]ingest.Event, error) {
	rows, err := s.pool.Query(ctx, learnerSQL, orgID, userID, sim, r.From, r.To, limit)
	if err != nil {
		return nil, err
	}
	out := make([]ingest.Event, 0)
	for rows.Next() {
		var (
			e    ingest.Event
			typ  string
			meta string
		)
		if err := rows.Scan(&e.ID, &e.SessionID, &e.Simulator, &e.Scenario, &e.Step, &typ, &e.Tool, &e.Action,
			&e.ErrorCode, &e.Correct, &e.DurationMs, &e.Timestamp, &e.ReceivedAt, &meta, &e.UserID, &e.OrgID); err != nil {
			rows.Close()
			return nil, err
		}
		e.Type = ingest.EventType(typ)
		if meta != "" {
			e.Meta = json.RawMessage(meta)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
