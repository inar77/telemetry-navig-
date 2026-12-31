// Package store definiuje interfejs magazynu zdarzeń i typy statystyk.
package store

import (
	"context"
	"time"

	"github.com/navig/navig-telemetry/internal/ingest"
)

type Range struct {
	From, To time.Time
}

// HeatmapCell — kursant × krok.
type HeatmapCell struct {
	UserID      string `json:"userId"`
	Step        string `json:"step"`
	Attempts    int64  `json:"attempts"`
	Completions int64  `json:"completions"`
	Errors      int64  `json:"errors"`
	Hints       int64  `json:"hints"`
	AvgMs       int64  `json:"avgMs"`
}

type ErrorStat struct {
	Step      string `json:"step"`
	ErrorCode string `json:"errorCode"`
	Count     int64  `json:"count"`
	Learners  int64  `json:"learners"`
}

type SimulatorOverview struct {
	Simulator        string  `json:"simulator"`
	Learners         int64   `json:"learners"`
	Sessions         int64   `json:"sessions"`
	SessionsFinished int64   `json:"sessionsFinished"`
	SessionsPassed   int64   `json:"sessionsPassed"`
	Errors           int64   `json:"errors"`
	PassRate         float64 `json:"passRate"`
	ActiveLast5Min   int64   `json:"activeLast5Min"`
}

type Store interface {
	InsertEvents(ctx context.Context, events []ingest.Event) error
	Heatmap(ctx context.Context, orgID, simulator string, r Range) ([]HeatmapCell, error)
	TopErrors(ctx context.Context, orgID, simulator string, r Range, limit int) ([]ErrorStat, error)
	Overview(ctx context.Context, orgID string, r Range) ([]SimulatorOverview, error)
	LearnerEvents(ctx context.Context, orgID, userID, simulator string, r Range, limit int) ([]ingest.Event, error)
	Ping(ctx context.Context) error
}
