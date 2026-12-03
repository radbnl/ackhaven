package app_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"relay/internal/forward"
	"relay/internal/source"
	"relay/internal/store"
)

func withMirrorLen(n int) option { return func(s *settings) { s.mirrorLen = n } }

// mirrored returns a source input that mirrors to target for the next hour.
func (h *harness) mirrored(name, target, mirrorTarget string) source.Input {
	return source.Input{Name: name, Target: target, MirrorTarget: mirrorTarget,
		MirrorUntil: h.clock.Now().Add(time.Hour).Format("2006-01-02 15:04"), MirrorTimeout: "30"}
}

func (h *harness) mirrorLog() []store.MirrorEntry {
	h.t.Helper()
	list, err := h.app.Store().ListMirrorLog(context.Background(), 500)
	if err != nil {
		h.t.Fatal(err)
	}
	return list
}

func TestMirror28_EveryEventReachesBothTargets(t *testing.T) {
	p, m := newPortal(t), newPortal(t)
	h := start(t, withEnv("MIRROR_SECRET", "een-apart-geheim-voor-de-ontwikkelomgeving"))
	h.addSource(h.mirrored("shop", p.URL()+"/hooks", m.URL()+"/dev"))
	in := h.mirrored("api", p.URL()+"/api", m.URL()+"/devapi")
	in.Mode = "passthrough"
	h.addSource(in)

	var ids []string
	for i := 1; i <= 3; i++ {
		a := h.post("/in/shop/order?n="+strconv.Itoa(i), jsonHeader(), []byte(`{"n":`+strconv.Itoa(i)+`}`))
		ids = append(ids, a.EventID)
		h.waitStatus("shop", a.EventID, store.StatusDelivered)
	}
	real, copies := p.WaitFor(3), m.WaitFor(3)
	for i := 0; i < 3; i++ {
		r, c := real[i], copies[i]
		if c.Method != r.Method || string(c.Body) != string(r.Body) || r.URI != "/hooks/order?n="+strconv.Itoa(i+1) || c.URI != "/dev/order?n="+strconv.Itoa(i+1) {
			t.Errorf("mirror %d: %s %s %q versus primary %s %s %q", i+1, c.Method, c.URI, c.Body, r.Method, r.URI, r.Body)
		}
		if c.Header.Get("X-Relay-Mirror") != "true" || r.Header.Get("X-Relay-Mirror") != "" {
			t.Errorf("mirror %d: X-Relay-Mirror copy=%q primary=%q", i+1, c.Header.Get("X-Relay-Mirror"), r.Header.Get("X-Relay-Mirror"))
		}
		for _, name := range []string{"X-Relay-Event-Id", "X-Relay-Source", "X-Relay-Received-At", "Content-Type"} {
			if c.Header.Get(name) != r.Header.Get(name) {
				t.Errorf("mirror %d: header %s differs", i+1, name)
			}
		}
		if c.Header.Get("X-Relay-Signature") != forward.Sign([]byte("een-apart-geheim-voor-de-ontwikkelomgeving"), ids[i], c.Body) {
			t.Errorf("mirror %d used the wrong signing key", i+1)
		}
		if r.Header.Get("X-Relay-Signature") != forward.Sign([]byte(testSecret), ids[i], r.Body) {
			t.Errorf("primary delivery %d used the wrong signing key", i+1)
		}
	}
	eventually(t, "three mirror log entries", func() bool { return len(h.mirrorLog()) == 3 })
	for _, e := range h.mirrorLog() {
		if e.Source != "shop" || e.StatusCode != 200 || e.Error != "" {
			t.Errorf("mirror_log: %+v", e)
		}
	}

	// Passthrough: only GET requests are copied.
	if resp, _ := h.send("POST", "/in/api/items", nil, []byte("x")); resp.StatusCode != 200 {
		t.Fatalf("passthrough POST returned %d", resp.StatusCode)
	}
	if resp, _ := h.send("GET", "/in/api/items?id=7", nil, nil); resp.StatusCode != 200 {
		t.Fatalf("passthrough GET returned %d", resp.StatusCode)
	}
	copies = m.WaitFor(4)
	if copies[3].Method != "GET" || copies[3].URI != "/devapi/items?id=7" || copies[3].Header.Get("X-Relay-Mirror") != "true" {
		t.Errorf("mirrored passthrough GET: %s %s", copies[3].Method, copies[3].URI)
	}
	never(t, "mirror of a passthrough POST", func() bool { return m.Count() > 4 })
}

func TestMirror29_BrokenMirrorChangesNothing(t *testing.T) {
	p, m := newPortal(t), newPortal(t)
	m.SetDown(true)
	h := start(t)
	h.addSource(h.mirrored("shop", p.URL(), m.URL()))

	a := h.post("/in/shop", nil, []byte("mirror offline"))
	if ev := h.waitStatus("shop", a.EventID, store.StatusDelivered); ev.Attempts != 1 || ev.LastError != "" {
		t.Fatalf("event during mirror outage: %d attempts, %q", ev.Attempts, ev.LastError)
	}
	eventually(t, "failed copy recorded in mirror log", func() bool { return len(h.mirrorLog()) == 1 })
	if e := h.mirrorLog()[0]; e.StatusCode != 0 || e.Error == "" {
		t.Errorf("mirror log during outage: %+v", e)
	}

	m.SetDown(false)
	m.SetStatus(500, "dev is stuk")
	b := h.post("/in/shop", nil, []byte("mirror 500"))
	h.waitStatus("shop", b.EventID, store.StatusDelivered)
	eventually(t, "second entry in mirror log", func() bool { return len(h.mirrorLog()) == 2 })
	if e := h.mirrorLog()[0]; e.StatusCode != 500 {
		t.Errorf("mirror log after 500: %+v", e)
	}
	h.clock.Advance(2 * time.Hour)
	never(t, "retry of a failed mirror", func() bool { return m.Count() > 1 || m.Refused() > 1 })
	if p.Count() != 2 {
		t.Fatalf("primary received %d requests", p.Count())
	}
}

func TestMirror30_HangingMirrorDoesNotDelayDelivery(t *testing.T) {
	p, m := newPortal(t), newPortal(t)
	m.Block()
	defer m.Release()
	h := start(t)
	h.addSource(h.mirrored("shop", p.URL(), m.URL())) // mirror_timeout 30 s

	started := time.Now()
	for i := 1; i <= 6; i++ {
		a := h.post("/in/shop", nil, []byte(strconv.Itoa(i)))
		h.waitStatus("shop", a.EventID, store.StatusDelivered)
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("six deliveries took %s while the mirror was stalled", took)
	}
	if m.Count() != 1 {
		t.Fatalf("stalled mirror received %d requests, expected only the first", m.Count())
	}
	if p.Count() != 6 {
		t.Fatalf("primary received %d requests", p.Count())
	}
}

func TestMirror31_NoCopiesAfterMirrorUntil(t *testing.T) {
	p, m := newPortal(t), newPortal(t)
	h := start(t)
	h.addSource(h.mirrored("shop", p.URL(), m.URL()))

	a := h.post("/in/shop", nil, []byte("voor"))
	h.waitStatus("shop", a.EventID, store.StatusDelivered)
	m.WaitFor(1)

	h.clock.Advance(time.Hour + time.Minute)
	for i := 0; i < 3; i++ {
		b := h.post("/in/shop", nil, []byte("na"))
		h.waitStatus("shop", b.EventID, store.StatusDelivered)
	}
	never(t, "mirror after expiration", func() bool { return m.Count() > 1 })
	if n := strings.Count(h.logs.String(), "mirroring expired"); n != 1 {
		t.Fatalf("mirror expiration was logged %d times, expected once", n)
	}
	if p.Count() != 4 {
		t.Fatalf("primary received %d requests", p.Count())
	}
}

func TestMirror32_MirrorSuccessDoesNotDeliver(t *testing.T) {
	p, m := newPortal(t), newPortal(t)
	p.SetDown(true)
	h := start(t)
	h.addSource(h.mirrored("shop", p.URL(), m.URL()))

	a := h.post("/in/shop", nil, []byte("x"))
	m.WaitFor(1)
	ev := h.waitAttempts("shop", a.EventID, 1)
	eventually(t, "successful copy in mirror log", func() bool { l := h.mirrorLog(); return len(l) == 1 && l[0].StatusCode == 200 })
	if ev.Status != store.StatusPending || ev.LastError == "" {
		t.Fatalf("event during primary outage: status %q, error %q", ev.Status, ev.LastError)
	}
	// Retries of the real delivery are not copied again.
	p.SetDown(false)
	h.clock.Advance(time.Minute)
	h.waitStatus("shop", a.EventID, store.StatusDelivered)
	never(t, "second mirror copy after repeated delivery", func() bool { return m.Count() > 1 })
}

func TestMirror33_FullQueueDropsOldest(t *testing.T) {
	p, m := newPortal(t), newPortal(t)
	m.Block()
	defer m.Release()
	h := start(t, withAdmin(), withMirrorLen(3))
	h.addSource(h.mirrored("shop", p.URL(), m.URL()))

	first := h.post("/in/shop", nil, []byte("1"))
	h.waitStatus("shop", first.EventID, store.StatusDelivered)
	m.WaitFor(1) // copy 1 is now hanging in the mirror target; the queue is empty
	for i := 2; i <= 10; i++ {
		a := h.post("/in/shop", nil, []byte(strconv.Itoa(i)))
		h.waitStatus("shop", a.EventID, store.StatusDelivered)
	}
	if p.Count() != 10 {
		t.Fatalf("primary received %d requests, expected 10", p.Count())
	}
	// Queue of 3: copies 2..7 were dropped, 8, 9 and 10 remain.
	a := h.loggedIn()
	if _, body := a.get("/mirror"); !strings.Contains(body, "<td>shop</td><td>0</td><td>0</td><td>6</td>") {
		t.Errorf("mirror page did not show six dropped copies")
	}
	m.Release()
	copies := m.WaitFor(4)
	var got []string
	for _, c := range copies {
		got = append(got, string(c.Body))
	}
	if s := strings.Join(got, ","); s != "1,8,9,10" {
		t.Fatalf("mirror received %s, expected 1,8,9,10", s)
	}
	eventually(t, "four mirror log entries", func() bool { return len(h.mirrorLog()) == 4 })
	if _, body := a.get("/mirror"); !strings.Contains(body, "<td>shop</td><td>4</td><td>0</td><td>6</td>") {
		t.Errorf("mirror page did not show four successful and six dropped copies")
	}
}
