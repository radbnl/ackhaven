// Package deliver hands stored events to the target: one deliverer per source,
// strictly in order of receipt. All state lives in the database: a deliverer
// only ever looks at the oldest pending event of its source, which gives
// strict order, backoff, the circuit breaker and resuming after a restart
// from one rule. That is also why `relay retry-now` and `relay replay` only
// need to change rows.
package deliver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync"
	"time"

	"relay/internal/forward"
	"relay/internal/source"
	"relay/internal/store"
)

const (
	OutcomeDelivered = "delivered"
	OutcomeRejected  = "rejected"
	OutcomeRetry     = "retry"

	maxErrorChars  = 300
	writeTimeout   = 10 * time.Second
	keptAttempts   = 256
	snippetReadMax = 4096
)

type Options struct {
	Store        *store.Store
	Sources      *source.Registry
	Client       *http.Client
	RelaySecret  []byte
	Backoff      []time.Duration
	Reject       map[int]bool
	Timeout      time.Duration
	PollInterval time.Duration
	Now          func() time.Time
	Log          *slog.Logger
}

// Attempt is the result of one delivery attempt, kept in memory for the
// test screen (the events table has no column for duration or status code).
type Attempt struct {
	EventRowID int64
	Number     int
	StatusCode int
	Duration   time.Duration
	Outcome    string
	Error      string
}

type Manager struct {
	slots chan struct{} // global in-flight delivery cap across all destinations
	o     Options

	// baseCtx is only cancelled when a shutdown runs out of time; requests
	// that are under way are then aborted and do not count as an attempt.
	baseCtx context.Context
	cancel  context.CancelFunc

	mu       sync.Mutex
	workers  map[workerKey]*worker
	assigned map[int64]slotAssignment
	last     map[workerKey]<-chan struct{} // done channel of the previous worker per queue
	closed   bool
	wg       sync.WaitGroup

	amu      sync.Mutex
	attempts map[int64]Attempt
	order    []int64
}

// workerKey names one queue: a source and one of its targets (0 = main).
type workerKey struct{ src, ep int64 }

type worker struct {
	key      workerKey
	wake     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	prev     <-chan struct{}
	stopOnce sync.Once

	// Used only when the source delivers several events at a time.
	pmu       sync.Mutex
	inflight  map[int64]bool
	running   sync.WaitGroup
	holdUntil int64 // after a connection failure the whole queue waits until then
}

func (w *worker) halt() { w.stopOnce.Do(func() { close(w.stop) }) }

func NewManager(o Options) *Manager {
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		o: o, baseCtx: ctx, cancel: cancel, slots: make(chan struct{}, 8),
		workers:  map[workerKey]*worker{},
		assigned: map[int64]slotAssignment{},
		last:     map[workerKey]<-chan struct{}{},
		attempts: map[int64]Attempt{},
	}
}

// Sync starts a deliverer for every enabled source and stops the ones whose
// source is gone or disabled. Deliverers are keyed by source ID, so a rename
// never restarts one. A stopped deliverer finishes its current attempt, and
// its successor waits for that, so two never work on the same source.
func (m *Manager) Sync(all []*source.Source) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	want := make(map[workerKey]bool, len(all))
	for _, s := range all {
		if !s.Enabled {
			continue
		}
		want[workerKey{src: s.ID}] = true
		for _, e := range s.Endpoints {
			if e.Enabled {
				want[workerKey{src: s.ID, ep: e.ID}] = true
			}
		}
	}
	for id, w := range m.workers {
		if !want[id] {
			w.halt()
			m.last[id] = w.done
			delete(m.workers, id)
		}
	}
	for id := range want {
		if _, running := m.workers[id]; running {
			continue
		}
		w := &worker{key: id, wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}), prev: m.last[id]}
		delete(m.last, id)
		m.workers[id] = w
		m.wg.Add(1)
		go m.run(w)
	}
}

// Wake makes the deliverer of a source look at its queue right away.
func (m *Manager) Wake(sourceID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, w := range m.workers {
		if key.src != sourceID {
			continue
		}
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

func (m *Manager) WakeAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, w := range m.workers {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

// Shutdown lets every deliverer finish its current attempt. When ctx ends
// first, the requests still under way are aborted; they stay pending.
func (m *Manager) Shutdown(ctx context.Context) {
	m.mu.Lock()
	m.closed = true
	for _, w := range m.workers {
		w.halt()
	}
	m.mu.Unlock()

	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		m.cancel()
		<-done
	}
	m.cancel()
}

// LastAttempt returns the most recent attempt for an event, if still known.
func (m *Manager) LastAttempt(eventRowID int64) (Attempt, bool) {
	m.amu.Lock()
	defer m.amu.Unlock()
	a, ok := m.attempts[eventRowID]
	return a, ok
}

func (m *Manager) record(a Attempt) {
	m.amu.Lock()
	defer m.amu.Unlock()
	if _, seen := m.attempts[a.EventRowID]; !seen {
		m.order = append(m.order, a.EventRowID)
		if len(m.order) > keptAttempts {
			delete(m.attempts, m.order[0])
			m.order = m.order[1:]
		}
	}
	m.attempts[a.EventRowID] = a
}

func (m *Manager) run(w *worker) {
	defer m.wg.Done()
	defer close(w.done)
	defer w.running.Wait()
	if w.prev != nil {
		select {
		case <-w.prev:
		case <-m.baseCtx.Done():
			return
		}
	}
	for {
		select {
		case <-w.stop:
			return
		default:
		}
		wait := m.step(w)
		if wait <= 0 {
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-w.stop:
			timer.Stop()
			return
		case <-w.wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// step handles at most one event and returns how long to wait before the
// next look (0: look again at once). It never sleeps longer than the poll
// interval, so changes made by another process are picked up quickly.
func (m *Manager) step(w *worker) (wait time.Duration) {
	poll := m.o.PollInterval
	defer func() {
		if r := recover(); r != nil {
			m.o.Log.Error("unexpected delivery worker error", "source_id", w.key.src, "error", fmt.Sprint(r))
			wait = poll
		}
	}()
	src, _, ok := m.target(w.key)
	if !ok {
		return poll
	}
	if src.Concurrency > 1 {
		return m.stepParallel(w, src)
	}
	// Parallel attempts still own their pending rows until they record an
	// outcome. Drain them before the serial worker selects the queue head.
	w.running.Wait()
	id, dueAt, ok, err := m.o.Store.HeadPending(m.baseCtx, src.Name, w.key.ep)
	if err != nil {
		if m.baseCtx.Err() == nil {
			m.o.Log.Error("cannot read queue", "source", src.Name, "error", err.Error())
		}
		return poll
	}
	if !ok {
		return poll
	}
	if now := m.o.Now().Unix(); dueAt > now {
		// Circuit breaker: after a failed attempt the whole source waits for
		// the planned time of its oldest event.
		if d := time.Duration(dueAt-now) * time.Second; d < poll {
			return d
		}
		return poll
	}
	// Look again right before sending: the source may have been disabled or
	// removed while this step was reading the queue.
	select {
	case <-w.stop:
		return poll
	default:
	}
	if err := m.attempt(w, id, nil); err != nil {
		if m.baseCtx.Err() == nil {
			m.o.Log.Error("could not record delivery outcome", "source", src.Name, "row_id", id, "error", err.Error())
		}
		return poll
	}
	return 0
}

// target resolves a queue to its source and the URL to deliver to. It is
// false while the source or the extra target is gone, disabled or paused.
func (m *Manager) target(key workerKey) (*source.Source, string, bool) {
	src, ok := m.o.Sources.ByID(key.src)
	if !ok || !src.Enabled || src.Paused {
		return nil, "", false
	}
	if key.ep == 0 {
		return src, src.Target, true
	}
	e, ok := src.Endpoint(key.ep)
	if !ok || !e.Enabled {
		return nil, "", false
	}
	return src, e.Target, true
}

func (m *Manager) attempt(w *worker, id int64, hold *int64) error {
	// Wait before loading the body. Stopping a source or shutting down must
	// also release workers that are waiting for an available delivery slot.
	if !m.acquireSlot(w, id) {
		return nil
	}
	defer m.releaseSlot(id)
	src, target, ok := m.target(w.key)
	if !ok {
		return nil
	}
	ev, err := m.o.Store.Event(m.baseCtx, id, -1)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if ev.Status != store.StatusPending {
		return nil
	}
	number := ev.Attempts + 1
	single := ev.Headers[store.HeaderSingleAttempt] != ""
	lg := m.o.Log.With("source", src.Name, "event_id", ev.EventID, "row_id", ev.ID, "attempt", number)

	ctx, cancel := context.WithTimeout(m.baseCtx, m.o.Timeout)
	defer cancel()
	req, err := forward.NewRequest(ctx, forward.Params{
		Kind:       forward.Deliver,
		Target:     target,
		EventType:  ev.EventType,
		AppendPath: true,
		Method:     ev.Method,
		Path:       ev.Path,
		Query:      ev.Query,
		Headers:    ev.Headers,
		Body:       ev.Body,
		Source:     src.Name,
		EventID:    ev.EventID,
		Attempt:    number,
		ReceivedAt: ev.ReceivedAt,
		Secret:     m.o.RelaySecret,
	})
	if err != nil {
		// This can never succeed, so it must not block the source for ever.
		msg := "could not build request: " + err.Error()
		lg.Warn("event rejected: could not build request")
		m.record(Attempt{EventRowID: id, Number: number, Outcome: OutcomeRejected, Error: msg})
		return m.write(func(c context.Context) error { return m.o.Store.MarkRejected(c, id, number, msg, 0) })
	}

	var finishTiming func()
	if ev.ReceivedAtMs != 0 && ev.FirstSentAtMs == 0 {
		req, finishTiming = m.traceFirstSend(req, id)
	}
	started := time.Now()
	resp, err := m.o.Client.Do(req)
	duration := time.Since(started)
	if finishTiming != nil {
		finishTiming()
	}
	if err != nil {
		if m.baseCtx.Err() != nil {
			return nil // aborted by shutdown: not an attempt, the event stays pending
		}
		return m.failed(lg, id, number, 0, forward.SafeError(err), duration, single, hold)
	}
	snippet := readSnippet(resp.Body)
	resp.Body.Close()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode <= 299:
		lg.Info("event delivered", "status", resp.StatusCode, "duration_ms", duration.Milliseconds())
		m.record(Attempt{EventRowID: id, Number: number, StatusCode: resp.StatusCode, Duration: duration, Outcome: OutcomeDelivered})
		now := m.o.Now().Unix()
		return m.write(func(c context.Context) error {
			return m.o.Store.MarkDelivered(c, id, number, now, duration.Milliseconds())
		})
	case m.o.Reject[resp.StatusCode]:
		msg := statusError(resp.StatusCode, snippet)
		lg.Warn("event rejected by destination; it will not be retried", "status", resp.StatusCode, "duration_ms", duration.Milliseconds())
		m.record(Attempt{EventRowID: id, Number: number, StatusCode: resp.StatusCode, Duration: duration, Outcome: OutcomeRejected, Error: msg})
		return m.write(func(c context.Context) error {
			return m.o.Store.MarkRejected(c, id, number, msg, duration.Milliseconds())
		})
	default:
		return m.failed(lg, id, number, resp.StatusCode, statusError(resp.StatusCode, snippet), duration, single, hold)
	}
}

// Record when the HTTP transport writes the request headers. Run the database
// write off the transport goroutine, so it cannot delay the request body or
// inflate the destination's measured response time.
func (m *Manager) traceFirstSend(req *http.Request, id int64) (*http.Request, func()) {
	var once sync.Once
	done := make(chan struct{})
	trace := &httptrace.ClientTrace{WroteHeaders: func() {
		once.Do(func() {
			at := m.o.Now().UnixMilli()
			go func() {
				defer close(done)
				if err := m.write(func(ctx context.Context) error { return m.o.Store.RecordFirstSend(ctx, id, at) }); err != nil {
					m.o.Log.Error("could not record first send time", "row_id", id, "error", err)
				}
			}()
		})
	}}
	return req.WithContext(httptrace.WithClientTrace(req.Context(), trace)), func() {
		// If connecting failed, no headers were written. Otherwise finish the
		// write before releasing this delivery to a retry or shutting down.
		once.Do(func() { close(done) })
		<-done
	}
}

func (m *Manager) failed(lg *slog.Logger, id int64, number, status int, msg string, duration time.Duration, single bool, hold *int64) error {
	if single {
		msg += " (test event: one attempt)"
		lg.Warn("test event was not delivered", "status", status, "duration_ms", duration.Milliseconds())
		m.record(Attempt{EventRowID: id, Number: number, StatusCode: status, Duration: duration, Outcome: OutcomeRejected, Error: msg})
		return m.write(func(c context.Context) error {
			return m.o.Store.MarkRejected(c, id, number, msg, duration.Milliseconds())
		})
	}
	backoff := m.backoff(number)
	next := m.o.Now().Add(backoff)
	nextUnix := next.Unix()
	if next.Nanosecond() > 0 {
		nextUnix++ // the database counts in whole seconds; never retry early
	}
	lg.Warn("delivery failed; retry scheduled according to backoff", "status", status,
		"duration_ms", duration.Milliseconds(), "next_attempt_in_s", int64(backoff/time.Second))
	m.record(Attempt{EventRowID: id, Number: number, StatusCode: status, Duration: duration, Outcome: OutcomeRetry, Error: msg})
	if hold != nil && status == 0 {
		*hold = nextUnix // the target is unreachable: no point in trying the rest now
	}
	return m.write(func(c context.Context) error {
		return m.o.Store.MarkRetry(c, id, number, nextUnix, msg, duration.Milliseconds())
	})
}

// backoff returns the wait after the n-th failed attempt; the last value
// keeps applying after that.
func (m *Manager) backoff(n int) time.Duration {
	i := n - 1
	if i >= len(m.o.Backoff) {
		i = len(m.o.Backoff) - 1
	}
	if i < 0 {
		return time.Minute
	}
	return m.o.Backoff[i]
}

// write stores an outcome with its own deadline, so that the result of a
// finished attempt is kept even while the relay is shutting down.
func (m *Manager) write(fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	return fn(ctx)
}

func readSnippet(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, snippetReadMax))
	return strings.TrimSpace(string(b))
}

// statusError is what goes into last_error: the status plus at most 300
// characters of the answer.
func statusError(status int, snippet string) string {
	msg := fmt.Sprintf("HTTP %d", status)
	if snippet == "" {
		return msg
	}
	snippet = strings.ToValidUTF8(snippet, "�")
	if runes := []rune(snippet); len(runes) > maxErrorChars {
		snippet = string(runes[:maxErrorChars])
	}
	return msg + ": " + snippet
}

// stepParallel is the step for a source that delivers several events at a
// time. Order is no longer guaranteed and one failing event does not hold up
// the others: each backs off on its own. Only when the target cannot be
// reached at all does the whole queue wait, so an outage does not cost a
// timeout per event.
func (m *Manager) stepParallel(w *worker, src *source.Source) time.Duration {
	poll := m.o.PollInterval
	now := m.o.Now().Unix()
	w.pmu.Lock()
	if w.inflight == nil {
		w.inflight = map[int64]bool{}
	}
	hold, busy := w.holdUntil, len(w.inflight)
	w.pmu.Unlock()
	if hold > now || busy >= src.Concurrency {
		return poll
	}
	ids, err := m.o.Store.DuePending(m.baseCtx, src.Name, w.key.ep, now, src.Concurrency+busy)
	if err != nil {
		if m.baseCtx.Err() == nil {
			m.o.Log.Error("cannot read queue", "source", src.Name, "error", err.Error())
		}
		return poll
	}
	for _, id := range ids {
		w.pmu.Lock()
		if w.inflight[id] || len(w.inflight) >= src.Concurrency {
			w.pmu.Unlock()
			continue
		}
		w.inflight[id] = true
		w.pmu.Unlock()
		w.running.Add(1)
		go func(id int64) {
			defer w.running.Done()
			var holdUntil int64
			defer func() {
				if r := recover(); r != nil {
					m.o.Log.Error("unexpected delivery worker error", "source_id", w.key.src, "error", fmt.Sprint(r))
				}
				w.pmu.Lock()
				delete(w.inflight, id)
				if holdUntil > w.holdUntil {
					w.holdUntil = holdUntil
				}
				w.pmu.Unlock()
				select {
				case w.wake <- struct{}{}:
				default:
				}
			}()
			if err := m.attempt(w, id, &holdUntil); err != nil && m.baseCtx.Err() == nil {
				m.o.Log.Error("could not record delivery outcome", "source", src.Name, "row_id", id, "error", err.Error())
			}
		}(id)
	}
	return poll
}
