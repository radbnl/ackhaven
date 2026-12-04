package public

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/config"
	"relay/internal/source"
	"relay/internal/store"
)

type quietWake struct{}

func (quietWake) Wake(int64) {}

type waitBody struct {
	started, allow chan struct{}
	reader         io.Reader
}

func (b *waitBody) Read(p []byte) (int, error) {
	select {
	case <-b.started:
	default:
		close(b.started)
	}
	<-b.allow
	return b.reader.Read(p)
}
func (b *waitBody) Close() error { return nil }

func TestBurstsWaitBeforeReadingAndDiskReserveProtectsFanout(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "sample.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	box, _ := source.NewBox(strings.Repeat("x", 48))
	log := slog.New(slog.DiscardHandler)
	reg := source.NewRegistry(st, box, time.Now, log)
	if _, err := reg.Import(ctx, []config.SourceSeed{{Name: "shop", Target: "https://shop.invalid/orders"}}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Reload(ctx); err != nil {
		t.Fatal(err)
	}
	src, _ := reg.ByName("shop")
	fe, err := reg.AddEndpoint(ctx, src.ID, "archive", "https://archive.invalid/orders", "", source.Actor{})
	if err != nil || len(fe) > 0 {
		t.Fatal(fe, err)
	}
	var free atomic.Uint64
	free.Store(1 << 30)
	h := NewHandler(Options{Sources: reg, Store: st, Waker: quietWake{}, MaxActiveReceives: 1, MaxBodyBytes: 1024, DiskFree: func(string) (uint64, error) { return free.Load(), nil }, Now: time.Now, Log: log})
	first := &waitBody{make(chan struct{}), make(chan struct{}), strings.NewReader("a")}
	second := &waitBody{make(chan struct{}), make(chan struct{}), strings.NewReader("b")}
	send := func(b *waitBody) chan int {
		ch := make(chan int, 1)
		go func() {
			r := httptest.NewRequest("POST", "/in/shop", b)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			ch <- w.Code
		}()
		return ch
	}
	a := send(first)
	<-first.started
	b := send(second)
	select {
	case <-second.started:
		t.Fatal("second body read before capacity available")
	case <-time.After(25 * time.Millisecond):
	}
	close(first.allow)
	if got := <-a; got != 200 {
		t.Fatal(got)
	}
	<-second.started
	free.Store(MinFreeBytes + 48000)
	close(second.allow)
	if got := <-b; got != 503 {
		t.Fatalf("expected fan-out reserve refusal, got %d", got)
	}
	rows, err := st.ListEvents(ctx, store.EventFilter{Source: "shop", Limit: 10})
	if err != nil || len(rows) != 2 {
		t.Fatalf("unexpected partial write: %d rows, %v", len(rows), err)
	}
	free.Store(1 << 30)
	r := httptest.NewRequest("POST", "/in/shop", strings.NewReader("b"))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}

func TestVerificationRequiredBeforeReadingBody(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	box, err := source.NewBox(strings.Repeat("x", 48))
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	reg := source.NewRegistry(st, box, time.Now, log)
	if _, err := reg.Import(ctx, []config.SourceSeed{{Name: "shop", Target: "https://shop.invalid"}}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Reload(ctx); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(Options{Sources: reg, Log: log, RequireSourceVerification: true, MaxBodyBytes: 1024})
	req := httptest.NewRequest("POST", "/in/shop", strings.NewReader("sample"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 403 {
		t.Fatalf("unverified source returned %d", rec.Code)
	}
	payload, err := io.ReadAll(req.Body)
	if err != nil || string(payload) != "sample" {
		t.Fatal("body was consumed")
	}
}

func TestIntakePeakTracksOverlappingReservations(t *testing.T) {
	now := time.Unix(100, 0)
	h := NewHandler(Options{MaxActiveReceives: 2, Now: func() time.Time { return now }})
	first, _ := h.reserveReceive(context.Background(), 1)
	now = now.Add(time.Second)
	second, _ := h.reserveReceive(context.Background(), 2)
	first()
	now = now.Add(time.Second)
	third, _ := h.reserveReceive(context.Background(), 3)
	second()
	third()
	stats := h.IntakeStats()
	if stats.Peak != 2 || stats.PeakAt != 101 || stats.Active != 0 || stats.StartedAt != 100 || stats.Limit != 2 {
		t.Fatal(stats)
	}
}
