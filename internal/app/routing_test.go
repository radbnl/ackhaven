package app_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"relay/internal/source"
	"relay/internal/store"
)

func bodies(p *portal) string {
	var out []string
	for _, r := range p.Requests() {
		out = append(out, string(r.Body))
	}
	return strings.Join(out, " | ")
}

// Event type, routing by type, several targets with their own queue, and
// several URLs for one source.
func TestRouting_TypesTargetsAndAliases(t *testing.T) {
	main, books, all := newPortal(t), newPortal(t), newPortal(t)
	h := start(t, withAdmin())
	a := h.loggedIn()

	form := sourceForm("warehouse", main.URL()+"/hoofd")
	form.Set("event_field", "event")
	form.Set("event_filter", "receipts.*")
	if resp, _ := a.post("/sources", form); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("creating source returned %d", resp.StatusCode)
	}
	src := h.sourceByPrefix("warehouse-")
	base := fmt.Sprintf("/sources/%d", src.ID)
	add := func(path string, v url.Values) {
		t.Helper()
		a.get(base)
		if resp, body := a.post(base+path, v); resp.StatusCode != http.StatusSeeOther {
			t.Fatalf("POST %s returned %d: %s", path, resp.StatusCode, body[:min(len(body), 300)])
		}
	}
	add("/endpoints", url.Values{"endpoint_name": {"boekhouding"}, "endpoint_target": {books.URL() + "/boek"}, "endpoint_filter": {"orders.*, receipts.completed"}})
	add("/endpoints", url.Values{"endpoint_name": {"archief"}, "endpoint_target": {all.URL() + "/alles"}})
	add("/aliases", url.Values{"alias": {"warehouse-test"}})

	src, _ = h.app.Sources().ByID(src.ID)
	if len(src.Endpoints) != 2 || len(src.Aliases) != 1 {
		t.Fatalf("source has %d extra destinations and %d aliases", len(src.Endpoints), len(src.Aliases))
	}
	alias := src.Aliases[0].Name

	// The books target is down: its queue must not hold up the others.
	books.SetDown(true)
	send := func(name, body string) ack {
		return h.post("/in/"+name+"/pad?x=1", jsonHeader(), []byte(body))
	}
	r1 := send(src.Name, `{"event":"receipts.completed","n":1}`) // main, books, archive
	send(alias, `{"event":"orders.created","n":2}`)              // books, archive (via the extra URL)
	send(src.Name, `{"event":"receipts.created","n":3}`)         // main, archive
	send(src.Name, `{"event":"products.changed","n":4}`)         // archive only
	send(src.Name, `geen json`)                                  // no type: archive only

	all.WaitFor(5)
	main.WaitFor(2)
	if got := bodies(main); got != `{"event":"receipts.completed","n":1} | {"event":"receipts.created","n":3}` {
		t.Errorf("primary received: %s", got)
	}
	if n := len(all.Requests()); n != 5 {
		t.Errorf("archive received %d requests, expected all 5", n)
	}
	if got := all.Requests()[1]; got.URI != "/alles/pad?x=1" || got.Header.Get("X-Relay-Event-Type") != "orders.created" || got.Header.Get("X-Relay-Source") != src.Name {
		t.Errorf("archive copy: %s, type %q, source %q", got.URI, got.Header.Get("X-Relay-Event-Type"), got.Header.Get("X-Relay-Source"))
	}
	if books.Count() != 0 || books.Refused() == 0 {
		t.Fatalf("accounting destination should be offline (%d received, %d refused)", books.Count(), books.Refused())
	}

	// Each target has its own row and status for the same request.
	var mainRow, bookRow *store.Event
	for _, ev := range h.events(src.Name) {
		if strings.HasPrefix(ev.EventID, r1.EventID) {
			switch {
			case ev.EndpointID == 0:
				mainRow = ev
			case ev.EndpointID == src.Endpoints[0].ID:
				bookRow = ev
			}
		}
	}
	if mainRow == nil || bookRow == nil || mainRow.Status != store.StatusDelivered || bookRow.Status != store.StatusPending || mainRow.EventType != "receipts.completed" {
		t.Fatalf("rows by destination: primary %+v, accounting %+v", mainRow, bookRow)
	}
	archiveRow := h.waitStatus(src.Name, fmt.Sprintf("%s#e%d", r1.EventID, src.Endpoints[1].ID), store.StatusDelivered)
	webhookPath := fmt.Sprintf("/events/webhook/%d", mainRow.ID)
	_, page := a.get("/events?status=pending&q=" + url.QueryEscape(bookRow.EventID))
	requirePageText(t, page, "2 of 3 delivered", "1 pending", "Primary destination", "boekhouding", "archief",
		`href="`+webhookPath+`"`, fmt.Sprintf(`href="/events/%d"`, bookRow.ID), fmt.Sprintf(`href="/events/%d"`, mainRow.ID))
	if strings.Count(page, `<details class="event-group">`) != 1 {
		t.Fatal("filtering for one waiting delivery should show one expandable webhook")
	}
	resp, page := a.get(webhookPath)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("webhook detail returned %d", resp.StatusCode)
	}
	requirePageText(t, page, r1.EventID, "2 of 3 delivered", "1 pending", "Primary destination", "boekhouding", "archief",
		"Received body", "Stored headers", "application/json", "&#34;event&#34;: &#34;receipts.completed&#34;",
		fmt.Sprintf(`href="/events/%d"`, mainRow.ID), fmt.Sprintf(`href="/events/%d"`, bookRow.ID), fmt.Sprintf(`href="/events/%d"`, archiveRow.ID))
	if strings.Contains(page, "orders.created") || strings.Contains(page, "/replay") {
		t.Fatal("webhook detail should contain only this webhook and actions should belong to individual deliveries")
	}
	_, page = a.get(fmt.Sprintf("/events/%d", bookRow.ID))
	requirePageText(t, page, `href="`+webhookPath+`"`, fmt.Sprintf(`action="/events/%d/replay"`, bookRow.ID))
	if resp, _ := a.get("/events/webhook/0"); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown webhook returned %d", resp.StatusCode)
	}

	books.SetDown(false)
	h.clock.Advance(61 * time.Second)
	books.WaitFor(2)
	if got := bodies(books); got != `{"event":"receipts.completed","n":1} | {"event":"orders.created","n":2}` {
		t.Errorf("accounting destination after recovery: %s", got)
	}

	// Without the catch-all target an unwanted type is kept but not forwarded.
	add(fmt.Sprintf("/endpoints/%d/toggle", src.Endpoints[1].ID), nil)
	skipped := send(src.Name, `{"event":"products.changed","n":6}`)
	ev := h.event(src.Name, skipped.EventID)
	if ev.Status != store.StatusRejected || !strings.Contains(ev.LastError, "not forwarded") || ev.Attempts != 0 {
		t.Errorf("event without a matching destination: %q %q", ev.Status, ev.LastError)
	}
	_, page = a.get("/events?q=" + url.QueryEscape(skipped.EventID))
	requirePageText(t, page, "No matching destination", fmt.Sprintf(`href="/events/%d"`, ev.ID))
	if strings.Contains(page, "0 of 1 delivered") {
		t.Fatal("a filtered webhook should show no destination")
	}
	_, page = a.get(fmt.Sprintf("/events/webhook/%d", ev.ID))
	requirePageText(t, page, skipped.EventID, "No matching destination", fmt.Sprintf(`href="/events/%d"`, ev.ID))
	requirePageText(t, page, "&#34;n&#34;: 6", "application/json")
	if strings.Contains(page, "0 of 1 delivered") {
		t.Fatal("filtered webhook detail should not count the retained request as a delivery")
	}
	never(t, "filtered event reached a destination", func() bool { return main.Count() > 2 || books.Count() > 2 || all.Count() > 5 })

	// Type is searchable; the extra URL can be withdrawn on its own.
	if _, page := a.get("/events?type=orders.created"); !strings.Contains(page, "orders.created") || strings.Contains(page, ">receipts.created<") {
		t.Error("event type filtering failed")
	}
	if _, page := a.get("/stats?days=1"); !strings.Contains(page, "By event type") || !strings.Contains(page, "receipts.completed") {
		t.Error("event type statistics are missing")
	}
	add(fmt.Sprintf("/aliases/%d/delete", src.Aliases[0].ID), nil)
	if resp, _ := h.send("POST", "/in/"+alias, nil, []byte("x")); resp.StatusCode != 404 {
		t.Errorf("revoked URL returned %d", resp.StatusCode)
	}
	if resp, _ := h.send("POST", "/in/"+src.Name, jsonHeader(), []byte(`{"event":"receipts.x"}`)); resp.StatusCode != 200 {
		t.Errorf("primary URL returned %d after revoking its alias", resp.StatusCode)
	}
	acts := h.auditActions()
	for _, want := range []string{"additional destination added", "additional URL added", "additional destination disabled", "additional URL removed"} {
		if acts[want] == 0 {
			t.Errorf("missing audit entry %q: %v", want, acts)
		}
	}

	// A filter needs to know where the type is.
	plain := h.addSource(source.Input{Name: "kaal", Target: main.URL()})
	a.get(fmt.Sprintf("/sources/%d", plain.ID))
	if resp, _ := a.post(fmt.Sprintf("/sources/%d/endpoints", plain.ID), url.Values{"endpoint_name": {"x"}, "endpoint_target": {books.URL()}, "endpoint_filter": {"a.*"}}); resp.StatusCode != 422 {
		t.Errorf("filter without event type field returned %d, expected 422", resp.StatusCode)
	}
	_ = context.Background
}

func TestMatchFilter(t *testing.T) {
	cases := []struct {
		filter, typ string
		want        bool
	}{
		{"", "anything", true}, {"", "", true},
		{"receipts.*", "receipts.completed", true}, {"receipts.*", "receipts.a.b", true}, {"receipts.*", "orders.created", false},
		{"orders.created", "orders.created", true}, {"orders.created", "orders.created2", false},
		{"a.*, b.*", "b.x", true}, {"a.*,b.*", "c.x", false},
		{"*.completed", "receipts.completed", true}, {"*.completed", "receipts.created", false},
		{"receipts.*", "", false}, {"*", "", true},
	}
	for _, c := range cases {
		if got := source.MatchFilter(c.filter, c.typ); got != c.want {
			t.Errorf("MatchFilter(%q, %q) = %v", c.filter, c.typ, got)
		}
	}
}

// With more than one delivery at a time a slow or failing event does not
// hold up the rest, and an unreachable target still makes the queue wait.
func TestParallelDelivery(t *testing.T) {
	p := newPortal(t)
	h := start(t, withAdmin())
	src := h.addSource(source.Input{Name: "druk", Target: p.URL(), Concurrency: "3"})
	if src.Concurrency != 3 {
		t.Fatalf("concurrency %d", src.Concurrency)
	}
	p.Respond(func(_ int, r recorded) reply {
		if string(r.Body) == "gif" {
			return reply{Status: 500}
		}
		return reply{Status: 200}
	})
	poison := h.post("/in/druk", nil, []byte("gif"))
	var ids []string
	for i := 0; i < 8; i++ {
		ids = append(ids, h.post("/in/druk", nil, []byte(fmt.Sprintf("ok-%d", i))).EventID)
	}
	for _, id := range ids {
		h.waitStatus("druk", id, store.StatusDelivered)
	}
	if ev := h.waitAttempts("druk", poison.EventID, 1); ev.Status != store.StatusPending {
		t.Fatalf("failing event: %q", ev.Status)
	}

	// Three at a time, never more.
	before := p.Count()
	p.Block()
	for i := 0; i < 6; i++ {
		h.post("/in/druk", nil, []byte(fmt.Sprintf("blok-%d", i)))
	}
	eventually(t, "three concurrent deliveries", func() bool { return p.Count() == before+3 })
	never(t, "more than three concurrent deliveries", func() bool { return p.Count() > before+3 })
	p.Release()
	eventually(t, "remaining deliveries complete", func() bool { return p.Count() == before+6 })

	// Unreachable target: one failure makes the whole queue wait.
	p.SetDown(true)
	for i := 0; i < 6; i++ {
		h.post("/in/druk", nil, []byte("offline"))
	}
	eventually(t, "attempt to reach the offline destination", func() bool { return p.Refused() >= 1 })
	never(t, "each event made its own attempt during the outage", func() bool { return p.Refused() > 3 })

	a := h.loggedIn()
	if _, page := a.get("/stats"); !strings.Contains(page, "Hourly traffic and delays") || !strings.Contains(page, "Destination response time") {
		t.Error("load statistics are missing")
	}
	if _, page := a.get(fmt.Sprintf("/sources/%d", src.ID)); !strings.Contains(page, `name="concurrency" value="3"`) {
		t.Error("form did not show the setting")
	}
	if _, fe, _ := h.app.Sources().Create(context.Background(), source.Input{Name: "teveel", Target: p.URL(), Concurrency: "50", Enabled: true}, source.Actor{}); fe["concurrency"] == "" {
		t.Error("excessive value accepted")
	}
}

func TestLowerConcurrencyDrainsActiveDeliveries(t *testing.T) {
	target := newPortal(t)
	h := start(t)
	in := source.Input{Name: "orders", Target: target.URL(), Concurrency: "3", Enabled: true}
	src := h.addSource(in)
	target.Block()
	defer target.Release()
	first := h.post("/in/orders", nil, []byte("first"))
	second := h.post("/in/orders", nil, []byte("second"))
	eventually(t, "both parallel requests active", func() bool { return target.Count() == 2 })

	in.Concurrency = "1"
	if fe, err := h.app.Sources().Update(context.Background(), src.ID, in, source.Actor{}); err != nil || len(fe) != 0 {
		t.Fatal(fe, err)
	}
	third := h.post("/in/orders", nil, []byte("third"))
	never(t, "serial delivery before both active requests finish", func() bool { return target.Count() > 2 })
	target.Release()

	for _, id := range []string{first.EventID, second.EventID, third.EventID} {
		h.waitStatus("orders", id, store.StatusDelivered)
	}
	got := target.Requests()
	if len(got) != 3 || got[2].Header.Get("X-Relay-Event-Id") != third.EventID {
		t.Fatalf("unexpected deliveries after lowering concurrency: %s", bodies(target))
	}
}

func TestEndpointRemovedBeforeIntakeCommits(t *testing.T) {
	// Run the configuration change at the reserve check, after route selection
	// and before the queue transaction starts.
	beforeCommit := make(chan func(), 1)
	h := start(t, withDiskFree(func(string) (uint64, error) {
		select {
		case change := <-beforeCommit:
			change()
		default:
		}
		return 1 << 30, nil
	}))
	target := newPortal(t)
	src := h.addSource(source.Input{Name: "orders", Target: target.URL(), IDHeader: "X-Delivery-ID"})
	reg := h.app.Sources()
	ctx := context.Background()
	if fe, err := reg.AddEndpoint(ctx, src.ID, "archive", target.URL()+"/archive", "", source.Actor{}); err != nil || len(fe) > 0 {
		t.Fatal(fe, err)
	}
	src, _ = reg.ByID(src.ID)
	beforeCommit <- func() {
		if err := reg.RemoveEndpoint(ctx, src.ID, src.Endpoints[0].ID, source.Actor{}); err != nil {
			t.Error(err)
		}
	}
	headers := http.Header{"X-Delivery-ID": {"order-417"}}
	resp, _ := h.send("POST", "/in/orders", headers, nil)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" || len(h.events("orders")) != 0 {
		t.Fatal("a change to the selected route should roll back the entire batch and ask the sender to retry")
	}
	ev := h.post("/in/orders", headers, nil)
	h.waitStatus("orders", ev.EventID, store.StatusDelivered)
	if ev.Duplicate || target.Count() != 1 || len(h.events("orders")) != 1 {
		t.Fatal("the sender retry should queue one delivery for the remaining destination")
	}
}
