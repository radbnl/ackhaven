package app_test

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"relay/internal/source"
	"relay/internal/store"
)

func TestCLI_StatusPendingAndSources(t *testing.T) {
	p := newPortal(t)
	p.Respond(func(_ int, r recorded) reply {
		if string(r.Body) == "stuk" {
			return reply{Status: 500, Body: "interne fout\nmet een tweede regel"}
		}
		return reply{Status: 200}
	})
	h := start(t)
	h.addSource(source.Input{Name: "goed", Target: p.URL()})
	h.addSource(source.Input{Name: "kapot", Target: p.URL(), VerifyType: "token", VerifyHeader: "X-Token", VerifySecret: "een-geheim-token"})

	a := h.post("/in/goed", nil, []byte("heel"))
	h.waitStatus("goed", a.EventID, store.StatusDelivered)
	b := h.post("/in/kapot", http.Header{"X-Token": {"een-geheim-token"}}, []byte("stuk"))
	h.waitAttempts("kapot", b.EventID, 1)
	h.clock.Advance(10 * time.Second)

	out, errOut, code := h.cli("status")
	if code != 0 {
		t.Fatalf("status: code %d, %s", code, errOut)
	}
	for _, want := range []string{"SOURCE", "goed", "kapot", "10 s", "Total pending: 1"} {
		if !strings.Contains(out, want) {
			t.Errorf("status output is missing %q:\n%s", want, out)
		}
	}

	out, _, code = h.cli("pending")
	if code != 0 || !strings.Contains(out, b.EventID) || !strings.Contains(out, "HTTP 500: interne fout met een tweede regel") || !strings.Contains(out, "in 50 s") {
		t.Errorf("pending (code %d):\n%s", code, out)
	}
	if strings.Contains(out, a.EventID) {
		t.Errorf("pending shows a delivered event:\n%s", out)
	}

	out, _, code = h.cli("sources")
	if code != 0 || !strings.Contains(out, "kapot") || !strings.Contains(out, "token (X-Token)") {
		t.Errorf("sources (code %d):\n%s", code, out)
	}
	if strings.Contains(out, "een-geheim-token") || strings.Contains(out, "v1:") {
		t.Errorf("sources exposes a secret:\n%s", out)
	}

	out, _, code = h.cli("check-config")
	if code != 0 || !strings.Contains(out, "is valid") || strings.Contains(out, testSecret) {
		t.Errorf("check-config (code %d):\n%s", code, out)
	}
}

// retry-now runs as another process: it only changes rows, and the running
// relay must pick that up without being told.
func TestCLI_RetryNowIsPickedUpByTheRunningRelay(t *testing.T) {
	p := newPortal(t)
	p.SetStatus(503, "")
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	a := h.post("/in/shop", nil, []byte("x"))
	h.waitAttempts("shop", a.EventID, 1)
	p.SetStatus(200, "")
	never(t, "retry before the clock advanced", func() bool { return p.Count() > 1 })

	out, errOut, code := h.cli("retry-now")
	if code != 0 || !strings.Contains(out, "1 event queued") {
		t.Fatalf("retry-now: code %d, %q, %q", code, out, errOut)
	}
	ev := h.waitStatus("shop", a.EventID, store.StatusDelivered)
	if ev.Attempts != 2 {
		t.Fatalf("attempts %d, expected 2", ev.Attempts)
	}
}

// Without this action one event that keeps failing blocks its source for ever.
func TestCLI_RejectUnblocksTheSource(t *testing.T) {
	p := newPortal(t)
	p.Respond(func(_ int, r recorded) reply {
		if string(r.Body) == "gif" {
			return reply{Status: 500}
		}
		return reply{Status: 200}
	})
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	poison := h.post("/in/shop", nil, []byte("gif"))
	next := h.post("/in/shop", nil, []byte("goed"))
	ev := h.waitAttempts("shop", poison.EventID, 1)
	h.clock.Advance(2 * time.Hour)
	h.waitAttempts("shop", poison.EventID, 2)
	if got := h.event("shop", next.EventID); got.Status != store.StatusPending || got.Attempts != 0 {
		t.Fatalf("next event should wait behind the failing event: %q, %d attempts", got.Status, got.Attempts)
	}

	out, errOut, code := h.cli("reject", "--id", strconv.FormatInt(ev.ID, 10))
	if code != 0 || !strings.Contains(out, "rejected") {
		t.Fatalf("reject: code %d, %q, %q", code, out, errOut)
	}
	h.waitStatus("shop", next.EventID, store.StatusDelivered)
	if got := h.event("shop", poison.EventID); got.Status != store.StatusRejected || !strings.Contains(got.LastError, "manually rejected") {
		t.Fatalf("rejected event: %q, %q", got.Status, got.LastError)
	}

	out, _, code = h.cli("reject", "--id", strconv.FormatInt(ev.ID, 10))
	if code != 0 || !strings.Contains(out, "No changes made") {
		t.Errorf("second rejection: code %d, %q", code, out)
	}
	audit, err := h.app.Store().ListAudit(t.Context(), 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range audit {
		if e.Action == "event rejected" && e.IP == "cli" && e.Source == "shop" {
			found = true
		}
	}
	if !found {
		t.Errorf("missing rejection audit entry: %+v", audit)
	}
}

func TestCLI_ReplayBySourceAndPeriod(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})
	h.addSource(source.Input{Name: "ander", Target: p.URL()})

	var ids []string
	for i := 0; i < 3; i++ {
		ids = append(ids, h.post("/in/shop", nil, []byte("s"+strconv.Itoa(i))).EventID)
		h.clock.Advance(time.Hour)
	}
	other := h.post("/in/ander", nil, []byte("a"))
	h.waitStatus("ander", other.EventID, store.StatusDelivered)
	h.waitStatus("shop", ids[2], store.StatusDelivered)
	if p.Count() != 4 {
		t.Fatalf("%d requests before replay", p.Count())
	}

	// The clock started at 12:00 local time; the events came in at 12:00,
	// 13:00 and 14:00. The window takes the middle one only.
	day := h.clock.Now().Format("2006-01-02")
	out, errOut, code := h.cli("replay", "--source=shop", "--since="+day+" 12:30", "--until="+day+" 14:00")
	if code != 0 || !strings.Contains(out, "1 event requeued") {
		t.Fatalf("replay: code %d, %q, %q", code, out, errOut)
	}
	reqs := p.WaitFor(5)
	if string(reqs[4].Body) != "s1" {
		t.Fatalf("replayed %q, expected s1", reqs[4].Body)
	}

	for _, args := range [][]string{{"replay"}, {"replay", "--id=1", "--source=shop"}, {"replay", "--source=shop", "--since=gisteren"}, {"onzin"}} {
		if _, _, code := h.cli(args...); code != 2 {
			t.Errorf("%v: exit code %d, expected 2", args, code)
		}
	}
	if out, _, code := h.cli("replay", "--source=bestaat-niet"); code != 0 || !strings.Contains(out, "No events requeued") {
		t.Errorf("replaying an unknown source: code %d, %q", code, out)
	}
}
