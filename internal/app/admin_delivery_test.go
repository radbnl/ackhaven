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

func requirePageText(t *testing.T, page string, fragments ...string) {
	t.Helper()
	for _, fragment := range fragments {
		if !strings.Contains(page, fragment) {
			t.Fatalf("page is missing %q", fragment)
		}
	}
}

func TestAdminVerificationStatusMatchesIntake(t *testing.T) {
	h := start(t, withAdmin(), withYAML("require_source_verification: true"))
	p := newPortal(t)
	src := h.addSource(source.Input{Name: "orders", Target: p.URL()})
	a := h.loggedIn()
	link := fmt.Sprintf(`href="/sources/%d#verification">Verification required</a>`, src.ID)
	for _, path := range []string{"/", "/sources"} {
		_, page := a.get(path)
		if !strings.Contains(page, link) || strings.Contains(page, ">healthy<") {
			t.Fatalf("%s did not flag the missing sender verification", path)
		}
	}
	if resp, _ := h.send("POST", "/in/orders", nil, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unconfigured source returned %d", resp.StatusCode)
	}
	form := sourceForm("", p.URL())
	form.Set("verify_type", "token")
	form.Set("verify_header", "X-Token")
	form.Set("verify_secret", "orders-test-token")
	if resp, _ := a.post(fmt.Sprintf("/sources/%d", src.ID), form); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("configure token: %d", resp.StatusCode)
	}
	for _, path := range []string{"/", "/sources"} {
		_, page := a.get(path)
		if strings.Contains(page, link) || !strings.Contains(page, ">healthy<") {
			t.Fatalf("%s did not clear the verification warning", path)
		}
	}
	ev := h.post("/in/orders", http.Header{"X-Token": {"orders-test-token"}}, nil)
	h.waitStatus("orders", ev.EventID, store.StatusDelivered)
}

func TestAllowUnsignedWebhooksForOneSource(t *testing.T) {
	h := start(t, withAdmin(), withYAML("require_source_verification: true"))
	receiver := newPortal(t)
	src := h.addSource(source.Input{Name: "legacy", Target: receiver.URL(), VerifyType: source.VerifyToken, VerifyHeader: "X-Token", VerifySecret: "old-token"})
	h.addSource(source.Input{Name: "unconfigured", Target: receiver.URL()})
	a := h.loggedIn()
	path := fmt.Sprintf("/sources/%d", src.ID)
	form := sourceForm("", receiver.URL())
	form.Set("verify_type", source.VerifyNone)
	if resp, _ := a.post(path, form); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("allow unsigned webhooks: %d", resp.StatusCode)
	}

	h.restart()
	a = h.loggedIn()
	_, page := a.get(path)
	requirePageText(t, page, `value="none" selected`, "No secret stored")
	ev := h.post("/in/legacy", nil, []byte("unsigned"))
	h.waitStatus("legacy", ev.EventID, store.StatusDelivered)
	if resp, _ := h.send("POST", "/in/unconfigured", nil, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("other source returned %d", resp.StatusCode)
	}

	form = sourceForm("", receiver.URL())
	form.Set("verify_type", source.VerifyToken)
	form.Set("verify_header", "X-Token")
	if resp, _ := a.post(path, form); resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("re-enabling token verification without a new secret returned %d", resp.StatusCode)
	}
	form.Set("verify_type", "")
	if resp, _ := a.post(path, form); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("restore installation default: %d", resp.StatusCode)
	}
	if resp, _ := h.send("POST", "/in/legacy", nil, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("source with exception removed returned %d", resp.StatusCode)
	}
}

func TestAdminRetryKeepsAlarmSourceBeyondFirstPage(t *testing.T) {
	h := start(t, withAdmin(), withYAML("alert_after_seconds: 1"))
	alpha, warehouse := newPortal(t), newPortal(t)
	alpha.SetStatus(503, "offline")
	warehouse.SetStatus(503, "offline")
	src := h.addSource(source.Input{Name: "alpha", Target: alpha.URL()})
	h.addSource(source.Input{Name: "warehouse", Target: warehouse.URL()})
	first := h.post("/in/alpha", nil, nil)
	h.waitAttempts("alpha", first.EventID, 1)
	// Fill the first page with alpha so the warehouse row is outside the unfiltered list.
	var rows []*store.Event
	for i := 0; i < 200; i++ {
		rows = append(rows, &store.Event{Source: "alpha", EventID: fmt.Sprintf("queued-%d", i), Method: "POST", ReceivedAt: h.clock.Now().Unix()})
	}
	if r, err := h.app.Store().InsertEvents(context.Background(), src.ID, rows); err != nil || r != store.Inserted {
		t.Fatal(r, err)
	}
	selected := h.post("/in/warehouse", nil, nil)
	h.waitAttempts("warehouse", selected.EventID, 1)
	h.clock.Advance(2 * time.Second)
	a := h.loggedIn()
	_, page := a.get("/")
	if !strings.Contains(page, `href="/queue?source=warehouse"`) || !strings.Contains(page, `href="/queue?source=alpha"`) {
		t.Fatal("delayed sources must each link to their own queue")
	}
	_, page = a.get("/queue")
	if !strings.Contains(page, "Retry 202 pending deliveries for all sources") || !strings.Contains(page, "warehouse (1)") {
		t.Fatal("queue scopes or totals were truncated to the first 200 rows")
	}
	_, page = a.get("/queue?source=warehouse")
	requirePageText(t, page, "Retry 1 pending delivery for warehouse",
		`type="hidden" name="source" value="warehouse"`, "<td>warehouse</td>")
	if strings.Contains(page, "<td>alpha</td>") {
		t.Fatal("warehouse queue included another source")
	}
	warehouse.SetStatus(204, "")
	resp, _ := a.post("/queue/retry", url.Values{"source": {"warehouse"}})
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/queue?ok=retried&source=warehouse" {
		t.Fatalf("retry lost its scope: %d %q", resp.StatusCode, resp.Header.Get("Location"))
	}
	h.waitStatus("warehouse", selected.EventID, store.StatusDelivered)
	if row := h.event("alpha", first.EventID); row.Attempts != 1 || row.NextAttemptAt <= h.clock.Now().Unix() {
		t.Fatal("warehouse retry changed alpha's backoff")
	}
	_, page = a.get(resp.Header.Get("Location"))
	if !strings.Contains(page, `value="warehouse" selected`) || strings.Contains(page, `action="/queue/retry"`) {
		t.Fatal("draining the queue must not switch the action to all sources")
	}
}

func TestAdminReplayShowsDestinationAndSkipsRemovedEndpoint(t *testing.T) {
	h := start(t, withAdmin())
	primary, archive := newPortal(t), newPortal(t)
	src := h.addSource(source.Input{Name: "orders", Target: primary.URL()})
	reg := h.app.Sources()
	ctx := context.Background()
	if fe, err := reg.AddEndpoint(ctx, src.ID, "archive", archive.URL(), "", source.Actor{}); err != nil || len(fe) > 0 {
		t.Fatal(fe, err)
	}
	src, _ = reg.ByID(src.ID)
	ep := src.Endpoints[0]
	ev := h.post("/in/orders", nil, []byte("order"))
	mainRow := h.waitStatus("orders", ev.EventID, store.StatusDelivered)
	copyRow := h.waitStatus("orders", fmt.Sprintf("%s#e%d", ev.EventID, ep.ID), store.StatusDelivered)
	path := fmt.Sprintf("/events/%d", copyRow.ID)
	a := h.loggedIn()
	resp, page := a.post(path+"/replay", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("replay confirmation returned %d", resp.StatusCode)
	}
	requirePageText(t, page, "archive ("+archive.URL()+")", "current status is delivered",
		"perform the original action again", `href="`+path+`">Cancel`)
	if row := h.event("orders", copyRow.EventID); row.Status != store.StatusDelivered || archive.Count() != 1 {
		t.Fatal("opening the confirmation requeued the event")
	}
	if err := reg.RemoveEndpoint(ctx, src.ID, ep.ID, source.Actor{}); err != nil {
		t.Fatal(err)
	}
	resp, page = a.post(path+"/replay", url.Values{"confirm": {"1"}})
	if resp.StatusCode != http.StatusConflict || !strings.Contains(page, "destination no longer exists") {
		t.Fatal("confirming a removed destination should report a conflict")
	}
	_, page = a.get(path)
	if strings.Contains(page, `action="`+path+`/replay"`) || !strings.Contains(page, "replay unavailable") {
		t.Fatal("removed destination still offers replay")
	}
	if out, _, code := h.cli("replay", fmt.Sprintf("--id=%d", copyRow.ID)); code != 0 || !strings.Contains(out, "No events requeued") {
		t.Fatalf("CLI replay: %d %s", code, out)
	}
	if out, _, code := h.cli("replay", "--source=orders"); code != 0 || !strings.Contains(out, "1 event requeued") {
		t.Fatalf("bulk replay: %d %s", code, out)
	}
	h.waitStatus("orders", mainRow.EventID, store.StatusDelivered)
	if row := h.event("orders", copyRow.EventID); row.Status != store.StatusDelivered || row.Attempts != copyRow.Attempts || row.DeliveredAt != copyRow.DeliveredAt {
		t.Fatal("bulk replay changed the historical delivery for the removed endpoint")
	}
	if archive.Count() != 1 || primary.Count() != 2 {
		t.Fatalf("unexpected request counts after bulk replay: archive=%d, primary=%d", archive.Count(), primary.Count())
	}
}
