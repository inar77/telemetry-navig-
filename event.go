// Package ingest definiuje zdarzenie telemetryczne i jego walidację.
package ingest

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

type EventType string

// Słownik zdarzeń — lekka wersja czasowników xAPI.
const (
	SessionStart   EventType = "session_start"
	SessionEnd     EventType = "session_end"     // correct=true => zaliczony
	StepStart      EventType = "step_start"
	StepComplete   EventType = "step_complete"   // durationMs = czas kroku
	Error          EventType = "error"           // errorCode = rodzaj błędu
	ToolUsed       EventType = "tool_used"       // np. multimetr, kamera IR
	ActionSelected EventType = "action_selected" // correct = trafna czy nie
	Hint           EventType = "hint"
)

var validTypes = map[EventType]bool{
	SessionStart: true, SessionEnd: true, StepStart: true, StepComplete: true,
	Error: true, ToolUsed: true, ActionSelected: true, Hint: true,
}

type Event struct {
	ID         string          `json:"id"`        // UUID od klienta (deduplikacja)
	SessionID  string          `json:"sessionId"`
	Simulator  string          `json:"simulator"` // np. "pv-rooftop", "hp-12"
	Scenario   string          `json:"scenario,omitempty"`
	Step       string          `json:"step,omitempty"`
	Type       EventType       `json:"type"`
	Tool       string          `json:"tool,omitempty"`
	Action     string          `json:"action,omitempty"`
	ErrorCode  string          `json:"errorCode,omitempty"`
	Correct    *bool           `json:"correct,omitempty"`
	DurationMs *int64          `json:"durationMs,omitempty"`
	Timestamp  time.Time       `json:"ts"`
	Meta       json.RawMessage `json:"meta,omitempty"`

	// Uzupełniane przez serwer z tokenu — klient nie może ich podrobić.
	UserID     string    `json:"userId"`
	OrgID      string    `json:"orgId"`
	ReceivedAt time.Time `json:"receivedAt"`
}

const (
	maxShort     = 64
	maxLong      = 128
	maxMetaBytes = 4096
	maxDuration  = int64(24 * time.Hour / time.Millisecond)
	maxFuture    = 5 * time.Minute
	maxPast      = 30 * 24 * time.Hour // offline: klient może dosłać zaległe
)

var (
	uuidRe  = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	slugRe  = regexp.MustCompile(`^[a-zA-Z0-9_.:\-]+$`)
	errMeta = errors.New("meta musi być obiektem JSON do 4 KB")
)

// Validate sprawdza zdarzenie i normalizuje czas. now = czas serwera.
func (e *Event) Validate(now time.Time) error {
	if !uuidRe.MatchString(e.ID) {
		return errors.New("id musi być UUID")
	}
	if err := slug("sessionId", e.SessionID, maxShort, true); err != nil {
		return err
	}
	if err := slug("simulator", e.Simulator, maxShort, true); err != nil {
		return err
	}
	if !validTypes[e.Type] {
		return fmt.Errorf("nieznany type %q", e.Type)
	}
	for _, f := range []struct {
		name, v string
	}{{"scenario", e.Scenario}, {"step", e.Step}, {"tool", e.Tool}, {"action", e.Action}, {"errorCode", e.ErrorCode}} {
		if err := slug(f.name, f.v, maxLong, false); err != nil {
			return err
		}
	}

	switch e.Type {
	case StepStart, StepComplete, Error:
		if e.Step == "" {
			return fmt.Errorf("%s wymaga pola step", e.Type)
		}
	}
	if e.Type == Error && e.ErrorCode == "" {
		return errors.New("error wymaga pola errorCode")
	}
	if e.Type == ToolUsed && e.Tool == "" {
		return errors.New("tool_used wymaga pola tool")
	}
	if e.Type == ActionSelected && e.Action == "" {
		return errors.New("action_selected wymaga pola action")
	}

	if e.DurationMs != nil && (*e.DurationMs < 0 || *e.DurationMs > maxDuration) {
		return errors.New("durationMs poza zakresem")
	}

	if e.Timestamp.IsZero() {
		e.Timestamp = now
	}
	if e.Timestamp.After(now.Add(maxFuture)) || e.Timestamp.Before(now.Add(-maxPast)) {
		return errors.New("ts poza dopuszczalnym zakresem")
	}
	e.Timestamp = e.Timestamp.UTC()

	if len(e.Meta) > 0 {
		if len(e.Meta) > maxMetaBytes {
			return errMeta
		}
		var obj map[string]any
		if json.Unmarshal(e.Meta, &obj) != nil {
			return errMeta
		}
	}
	return nil
}

func slug(name, v string, max int, required bool) error {
	if v == "" {
		if required {
			return fmt.Errorf("%s jest wymagany", name)
		}
		return nil
	}
	if len(v) > max {
		return fmt.Errorf("%s za długi (max %d)", name, max)
	}
	if !slugRe.MatchString(v) {
		return fmt.Errorf("%s: dozwolone litery, cyfry i _.:-", name)
	}
	return nil
}
