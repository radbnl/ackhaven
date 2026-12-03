// Package mirror sends a copy of each new request to the mirror target of
// its source. It has its own queue, goroutine and HTTP client per source and
// shares no lock, channel or transport with the real delivery, which it does
// not know about at all.
package mirror

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"relay/internal/forward"
	"relay/internal/source"
	"relay/internal/store"
)

const (
	DefaultQueueLen = 1000
	// maxQueueBytes bounds the bodies held per source, so a hanging mirror
	// target cannot eat the memory the real delivery needs.
	maxQueueBytes = 64 << 20
)

type Options struct {
	Store        *store.Store
	Sources      *source.Registry
	RelaySecret  []byte
	MirrorSecret []byte // empty: sign with RelaySecret
	QueueLen     int
	Now          func() time.Time
	Log          *slog.Logger
}

type Manager struct {
	retained atomic.Int64 // estimated bytes in all queues, including copies being sent
	o        Options
	client   *http.Client
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu      sync.Mutex
	workers map[int64]*worker
	closed  bool
}

type worker struct {
	id      int64
	mu      sync.Mutex
	queue   []*store.Event
	bytes   int
	notify  chan struct{}
	dropped atomic.Uint64
	expired int64 // mirror_until for which the end was already logged
}

func NewManager(o Options) *Manager {
	if o.QueueLen <= 0 {
		o.QueueLen = DefaultQueueLen
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{o: o, client: forward.NewClient(0, false), ctx: ctx, cancel: cancel, workers: map[int64]*worker{}}
}

func (m *Manager) worker(id int64) *worker {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	w := m.workers[id]
	if w == nil {
		w = &worker{id: id, notify: make(chan struct{}, 1)}
		m.workers[id] = w
		m.wg.Add(1)
		go m.run(w)
	}
	return w
}

// Enqueue queues a copy. It never blocks: when the queue is full the oldest
// copy is dropped and counted.
func (m *Manager) Enqueue(src *source.Source, ev *store.Event) {
	if src.MirrorTarget == "" {
		return
	}
	w := m.worker(src.ID)
	if w == nil {
		return
	}
	if !src.MirrorActive(m.o.Now()) {
		m.logExpired(w, src)
		return
	}
	copyOf := *ev
	cost := copyCost(ev)
	if cost > maxQueueBytes {
		w.dropped.Add(1)
		return
	}
	w.mu.Lock()
	// Evict locally first, preserving the per-source oldest-first policy.
	for len(w.queue) > 0 && (len(w.queue) >= m.o.QueueLen || w.bytes+cost > maxQueueBytes) {
		old := copyCost(w.queue[0])
		w.bytes -= old
		m.retained.Add(-int64(old))
		w.queue[0] = nil
		w.queue = w.queue[1:]
		w.dropped.Add(1)
	}
	// A slow mirror must not consume the real delivery's memory. The
	// global budget includes headers, metadata and the copy in flight.
	for {
		used := m.retained.Load()
		if used+int64(cost) > maxQueueBytes {
			w.mu.Unlock()
			w.dropped.Add(1)
			return
		}
		if m.retained.CompareAndSwap(used, used+int64(cost)) {
			break
		}
	}
	w.queue = append(w.queue, &copyOf)
	w.bytes += cost
	w.mu.Unlock()
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func copyCost(ev *store.Event) int {
	n := 512 + cap(ev.Body) + len(ev.Path) + len(ev.Query) + len(ev.EventID) + len(ev.EventType) + len(ev.Source)
	for k, v := range ev.Headers {
		n += 64 + len(k) + len(v)
	}
	return n
}

func (m *Manager) logExpired(w *worker, src *source.Source) {
	w.mu.Lock()
	first := w.expired != src.MirrorUntil
	w.expired = src.MirrorUntil
	w.mu.Unlock()
	if first {
		m.o.Log.Info("mirroring expired; no further copies will be sent", "source", src.Name)
	}
}

// Dropped is the number of copies dropped from a full queue since start.
func (m *Manager) Dropped(sourceID int64) uint64 {
	m.mu.Lock()
	w := m.workers[sourceID]
	m.mu.Unlock()
	if w == nil {
		return 0
	}
	return w.dropped.Load()
}

// Shutdown aborts the copy under way and discards what is still queued.
func (m *Manager) Shutdown() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.cancel()
	m.wg.Wait()
}

func (m *Manager) run(w *worker) {
	defer m.wg.Done()
	for {
		w.mu.Lock()
		var ev *store.Event
		if len(w.queue) > 0 {
			ev = w.queue[0]
			w.queue[0] = nil
			w.queue = w.queue[1:]
			w.bytes -= copyCost(ev)
		}
		w.mu.Unlock()
		if ev == nil {
			select {
			case <-m.ctx.Done():
				return
			case <-w.notify:
			}
			continue
		}
		if m.ctx.Err() != nil {
			return
		}
		m.send(w, ev)
		m.retained.Add(-int64(copyCost(ev)))
	}
}

// send makes the one attempt for this copy and records the result.
func (m *Manager) send(w *worker, ev *store.Event) {
	defer func() {
		if r := recover(); r != nil {
			m.o.Log.Error("unexpected mirror worker error", "source_id", w.id)
		}
	}()
	src, ok := m.o.Sources.ByID(w.id)
	if !ok || src.MirrorTarget == "" {
		return
	}
	if !src.MirrorActive(m.o.Now()) {
		m.logExpired(w, src)
		return
	}
	secret := m.o.MirrorSecret
	if len(secret) == 0 {
		secret = m.o.RelaySecret
	}
	entry := store.MirrorEntry{EventID: ev.EventID, Source: src.Name, At: m.o.Now().Unix()}
	ctx, cancel := context.WithTimeout(m.ctx, src.MirrorTimeout)
	defer cancel()
	req, err := forward.NewRequest(ctx, forward.Params{
		Kind: forward.Mirror, Target: src.MirrorTarget, AppendPath: true, Method: ev.Method, Path: ev.Path, Query: ev.Query,
		Drop:    func(name string) bool { return forward.SensitiveHeader(name, src.VerifyHeader) },
		Headers: ev.Headers, Body: ev.Body, Source: src.Name, EventID: ev.EventID, EventType: ev.EventType, Attempt: 1, ReceivedAt: ev.ReceivedAt, Secret: secret,
	})
	started := time.Now()
	if err != nil {
		entry.Error = "could not build request: " + err.Error()
	} else if resp, err := m.client.Do(req); err != nil {
		if m.ctx.Err() != nil {
			return
		}
		entry.Error = forward.SafeError(err)
	} else {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) // the answer is thrown away
		resp.Body.Close()
		entry.StatusCode = resp.StatusCode
	}
	entry.DurationMs = time.Since(started).Milliseconds()
	wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer wcancel()
	if err := m.o.Store.AddMirrorLog(wctx, entry); err != nil {
		m.o.Log.Error("could not write mirror_log", "source", src.Name, "error", err.Error())
	}
}
