package mirror

import (
	"relay/internal/source"
	"relay/internal/store"
	"testing"
	"time"
)

func TestGlobalMirrorBudget(t *testing.T) {
	// Keep the workers inert to simulate a busy destination without HTTP.
	now := time.Now()
	m := &Manager{o: Options{QueueLen: 1000, Now: func() time.Time { return now }}, workers: map[int64]*worker{}}
	body := make([]byte, 1<<20)
	for i := 1; i <= 128; i++ {
		id := int64(i)
		w := &worker{id: id, notify: make(chan struct{}, 1)}
		m.workers[id] = w
		src := &source.Source{}
		src.ID = id
		src.MirrorTarget = "https://mirror.invalid"
		src.MirrorUntil = now.Add(time.Hour).Unix()
		m.Enqueue(src, &store.Event{Body: body, Headers: map[string]string{"x": "metadata"}})
	}
	var count int
	var dropped uint64
	for _, w := range m.workers {
		count += len(w.queue)
		dropped += w.dropped.Load()
	}
	if count == 0 || count >= 64 || uint64(count)+dropped != 128 || m.retained.Load() > maxQueueBytes {
		t.Fatal(count, dropped, m.retained.Load())
	}
}
