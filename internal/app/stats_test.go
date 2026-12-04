package app_test

import (
	"strings"
	"testing"
	"time"

	"relay/internal/source"
	"relay/internal/store"
)

func TestAdminStats(t *testing.T) {
	p := newPortal(t)
	h := start(t, withAdmin())
	h.addSource(source.Input{Name: "shop", Target: p.URL()})
	h.addSource(source.Input{Name: "stil", Target: p.URL()})

	// Two days ago: one delivered. Today: one delivered after a retry, one rejected, one pending.
	old := h.post("/in/shop", nil, []byte("oud"))
	h.waitStatus("shop", old.EventID, store.StatusDelivered)
	h.clock.Advance(48 * time.Hour)
	p.Respond(func(n int, r recorded) reply {
		switch string(r.Body) {
		case "later":
			if n == 2 {
				return reply{Status: 500}
			}
		case "nee":
			return reply{Status: 422}
		case "hangt":
			return reply{Status: 503}
		}
		return reply{Status: 200}
	})
	later := h.post("/in/shop", nil, []byte("later"))
	h.waitAttempts("shop", later.EventID, 1)
	h.clock.Advance(90 * time.Second)
	h.waitStatus("shop", later.EventID, store.StatusDelivered)
	no := h.post("/in/shop", nil, []byte("nee"))
	h.waitStatus("shop", no.EventID, store.StatusRejected)
	hang := h.post("/in/shop", nil, []byte("hangt"))
	h.waitAttempts("shop", hang.EventID, 1)

	a := h.loggedIn()
	resp, body := a.get("/stats?days=7")
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	flat := strings.Join(strings.Fields(body), " ")
	for _, want := range []string{
		"<dt>Delivery records</dt><dd>4</dd>", "<dt>Delivered</dt><dd>2</dd>", "<dt>Rejected</dt><dd>1</dd>", "<dt>Pending</dt><dd>1</dd>",
		"<dt>Successful</dt><dd>66.7%</dd>", "<dt>Average attempts</dt><dd>1.25</dd>",
		"average 45 s, maximum 1 min",
		"<td>shop</td><td>4</td><td>2</td><td>1</td><td>1</td>",
		h.clock.Now().Format("2006-01-02") + "</td><td>3</td>",
		h.clock.Now().Add(-48*time.Hour).Format("2006-01-02") + "</td><td>1</td>",
		"7 days · by receipt date", "3 records · 1 delivered · 1 pending · 1 rejected",
		"average 90 s · maximum 90 s", `<rect class="plot-pending"`, `<rect class="plot-rejected"`,
	} {
		if !strings.Contains(flat, want) {
			t.Errorf("statistics are missing %q", want)
		}
	}
	if strings.Contains(flat, "<td>stil</td>") {
		t.Error("statistics included a source with no events")
	}
	if n := strings.Count(body, `class="chart-column"`); n != 3*7 {
		t.Errorf("7-day charts have %d columns", n)
	}
	_, today := a.get("/stats?days=1")
	requirePageText(t, today, "<dt>Delivery records</dt><dd>3</dd>", "Today · by receipt hour", "Destination response time")
	_, month := a.get("/stats?days=30")
	if n := strings.Count(month, `class="chart-column"`); n != 3*30 {
		t.Errorf("30-day charts have %d columns", n)
	}
	_, dashboard := a.get("/")
	requirePageText(t, dashboard, "Last 24 hours · by receipt hour", "Delivery volume", "Delivery delay")
	if n := strings.Count(dashboard, `class="chart-column"`); n != 2*24 {
		t.Errorf("dashboard charts have %d columns", n)
	}
}
