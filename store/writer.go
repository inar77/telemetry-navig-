package store

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/navig/navig-telemetry/internal/ingest"
)

// Writer zbiera zdarzenia w buforze i zapisuje partiami:
// gdy bufor osiągnie BatchSize albo minie FlushInterval — co pierwsze.
type Writer struct {
	store     Store
	batchSize int
	interval  time.Duration
	maxQueue  int
	onWritten func([]ingest.Event)
	log       *slog.Logger

	mu    sync.Mutex
	buf   []ingest.Event
	kick  chan struct{}
	stop  chan struct{}
	done  chan struct{}
	close sync.Once
}

func NewWriter(s Store, batchSize int, interval time.Duration, maxQueue int, onWritten func([]ingest.Event), log *slog.Logger) *Writer {
	return &Writer{
		store: s, batchSize: batchSize, interval: interval, maxQueue: maxQueue,
		onWritten: onWritten, log: log,
		kick: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
}

// Enqueue dodaje całą paczkę albo nic. false = bufor pełny.
func (w *Writer) Enqueue(evs []ingest.Event) bool {
	w.mu.Lock()
	if len(w.buf)+len(evs) > w.maxQueue {
		w.mu.Unlock()
		return false
	}
	w.buf = append(w.buf, evs...)
	full := len(w.buf) >= w.batchSize
	w.mu.Unlock()

	if full {
		select { // nieblokujące "szturchnięcie" pętli
		case w.kick <- struct{}{}:
		default:
		}
	}
	return true
}

func (w *Writer) QueueLen() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.buf)
}

// Run — główna pętla, uruchamiana w goroutine.
func (w *Writer) Run() {
	defer close(w.done)
	t := time.NewTicker(w.interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			w.flush()
		case <-w.kick:
			w.flush()
		case <-w.stop:
			w.flush() // dopisz resztę przed wyłączeniem
			return
		}
	}
}

func (w *Writer) Close(ctx context.Context) error {
	w.close.Do(func() { close(w.stop) })
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *Writer) flush() {
	w.mu.Lock()
	pending := w.buf
	w.buf = nil
	w.mu.Unlock()

	for start := 0; start < len(pending); start += w.batchSize {
		end := min(start+w.batchSize, len(pending))
		batch := pending[start:end]
		if err := w.writeWithRetry(batch); err != nil {
			w.requeue(pending[start:])
			return
		}
		if w.onWritten != nil {
			w.onWritten(batch)
		}
	}
}

func (w *Writer) writeWithRetry(batch []ingest.Event) error {
	var err error
	backoff := 200 * time.Millisecond
	for attempt := 1; attempt <= 3; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = w.store.InsertEvents(ctx, batch)
		cancel()
		if err == nil {
			return nil
		}
		w.log.Warn("zapis partii nieudany", "attempt", attempt, "size", len(batch), "err", err)
		time.Sleep(backoff)
		backoff *= 2
	}
	return err
}

// requeue odkłada niezapisane zdarzenia na początek bufora (deduplikacja po id = bezpieczne).
func (w *Writer) requeue(evs []ingest.Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	room := w.maxQueue - len(w.buf)
	if room <= 0 {
		w.log.Error("bufor pełny, zdarzenia utracone", "dropped", len(evs))
		return
	}
	if len(evs) > room {
		w.log.Error("bufor pełny, część zdarzeń utracona", "dropped", len(evs)-room)
		evs = evs[:room]
	}
	w.buf = append(append(make([]ingest.Event, 0, len(evs)+len(w.buf)), evs...), w.buf...)
}
