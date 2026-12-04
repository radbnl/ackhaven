package app_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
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

func TestFirstSendTimingPerDestination(t *testing.T) {
	h := start(t, withAdmin())
	primary, archive := newPortal(t), newPortal(t)
	primary.Block()
	archive.Block()
	defer primary.Release()
	defer archive.Release()
	primary.Respond(func(n int, _ recorded) reply {
		if n == 2 {
			return reply{Status: http.StatusServiceUnavailable}
		}
		return reply{Status: http.StatusOK}
	})
	src := h.addSource(source.Input{Name: "orders", Target: primary.URL()})
	h.post("/in/orders", nil, []byte("holds primary slot"))
	primary.WaitFor(1)
	fields, err := h.app.Sources().AddEndpoint(context.Background(), src.ID, "archive", archive.URL(), "", source.Actor{})
	if err != nil || len(fields) != 0 {
		t.Fatal(fields, err)
	}
	h.clock.Advance(875 * time.Millisecond)
	ack := h.post("/in/orders", nil, []byte("two destinations"))
	row := h.event("orders", ack.EventID)
	single := fmt.Sprintf("/events/%d", row.ID)
	group := fmt.Sprintf("/events/webhook/%d", row.ReceiptID)
	a := h.loggedIn()
	archive.WaitFor(1)
	// Archive has the request but has not replied. Primary is still queued.
	eventually(t, "independent send times while both rows are pending", func() bool {
		_, page := a.get(group)
		return strings.Contains(page, ">0 ms</td>") && strings.Contains(page, ">Awaiting first send</td>")
	})
	h.clock.Advance(137 * time.Millisecond) // crosses a whole-second boundary
	primary.Release()
	archive.Release()
	h.waitAttempts("orders", ack.EventID, 1)
	check := func() {
		t.Helper()
		_, detail := a.get(single)
		requirePageText(t, detail, "Time to first send</span><strong>137 ms</strong>")
		_, webhook := a.get(group)
		requirePageText(t, webhook, ">0 ms</td>", ">137 ms</td>")
	}
	check()
	h.clock.Advance(2 * time.Minute)
	h.waitStatus("orders", ack.EventID, store.StatusDelivered)
	h.restart()
	a = h.loggedIn()
	check()
	if resp, _ := a.post(single+"/replay", url.Values{"confirm": {"1"}}); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("replay returned %d", resp.StatusCode)
	}
	primary.WaitFor(4)
	h.waitStatus("orders", ack.EventID, store.StatusDelivered)
	check()
}

func TestQueueRemovesOnlyTheConfirmedDelivery(t *testing.T) {
	h := start(t, withAdmin())
	receiver := newPortal(t)
	receiver.SetDown(true)
	src := h.addSource(source.Input{Name: "orders", Target: receiver.URL()})
	fe, err := h.app.Sources().AddEndpoint(context.Background(), src.ID, "archive", receiver.URL()+"/archive", "", source.Actor{})
	if err != nil || len(fe) != 0 {
		t.Fatal(fe, err)
	}
	receipt := h.post("/in/orders", nil, []byte("order 42"))
	row := h.waitAttempts("orders", receipt.EventID, 1)
	a := h.loggedIn()
	_, queue := a.get("/queue?source=orders")
	path := fmt.Sprintf("/events/%d/reject?from=queue&source=orders", row.ID)
	requirePageText(t, queue, strings.ReplaceAll(path, "&", "&amp;"), "Remove from queue", "archive")
	resp, confirmation := a.post(path, nil)
	if resp.StatusCode != http.StatusOK || h.event("orders", receipt.EventID).Status != store.StatusPending {
		t.Fatal("opening the confirmation changed the queue")
	}
	requirePageText(t, confirmation, strings.ReplaceAll(path, "&", "&amp;"), `href="/queue?source=orders"`)
	for _, result := range []string{"rejected", "notpending"} {
		resp, _ = a.post(path, url.Values{"confirm": {"1"}})
		if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/queue?ok="+result+"&source=orders" {
			t.Fatalf("unexpected queue redirect: %d %q", resp.StatusCode, resp.Header.Get("Location"))
		}
	}
	_, queue = a.get("/queue?source=orders")
	requirePageText(t, queue, "archive", "Retry 1 pending delivery")
	if strings.Contains(queue, fmt.Sprintf(`href="/events/%d"`, row.ID)) || h.auditActions()["event rejected"] != 1 {
		t.Fatal("the removed delivery remained queued or the repeated request duplicated the audit entry")
	}
	_, webhook := a.get(fmt.Sprintf("/events/webhook/%d", row.ReceiptID))
	requirePageText(t, webhook, "1 rejected", "1 pending", "order 42")
}

func TestQueueCapacityDistinguishesEndpointAndGlobalLimits(t *testing.T) {
	h := start(t, withAdmin())
	receiver := newPortal(t)
	receiver.Block()
	defer receiver.Release()
	h.addSource(source.Input{Name: "orders", Target: receiver.URL(), Concurrency: "10"})
	a := h.loggedIn()
	for i := 0; i < 13; i++ {
		h.post("/in/orders", nil, []byte("order"))
	}
	receiver.WaitFor(8)
	eventually(t, "queue attributes every pending delivery to its current wait", func() bool {
		_, page := a.get("/queue")
		return strings.Count(page, "<td>Processing</td>") == 8 &&
			strings.Count(page, "<td>Waiting for global slot</td>") == 2 &&
			strings.Count(page, "<td>Waiting for endpoint slot</td>") == 3
	})
	for _, path := range []string{"/", "/stats", "/queue"} {
		_, page := a.get(path)
		requirePageText(t, page, "Global slots in use</dt><dd>8 / 8", "Waiting for endpoint slot</dt><dd>3", "Waiting for global slot</dt><dd>2")
	}
}

func TestQueueCapacityDistinguishesRetryFromOrdering(t *testing.T) {
	h := start(t, withAdmin())
	receiver := newPortal(t)
	receiver.SetStatus(503, "retry later")
	h.addSource(source.Input{Name: "orders", Target: receiver.URL()})
	first := h.post("/in/orders", nil, []byte("first"))
	h.waitAttempts("orders", first.EventID, 1)
	h.post("/in/orders", nil, []byte("second"))
	a := h.loggedIn()
	_, page := a.get("/queue")
	requirePageText(t, page, "Waiting for endpoint slot</dt><dd>0", "Retry scheduled</dt><dd>1", "Held by queue</dt><dd>1",
		"<td>Behind oldest retry</td>", "<td>Retry scheduled</td>")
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
	for i := 0; i < 200; i++ {
		ev := &store.Event{Source: "alpha", EventID: fmt.Sprintf("queued-%d", i), Method: "POST", ReceivedAt: h.clock.Now().Unix()}
		if r, err := h.app.Store().InsertEvent(context.Background(), src.ID, ev); err != nil || r != store.Inserted {
			t.Fatal(r, err)
		}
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
	requirePageText(t, page, "Held by queue</dt><dd>200", "Retry scheduled</dt><dd>2")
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

func TestLiveQueueAndBulkRemovalKeepSelectionsScoped(t *testing.T) {
	h := start(t, withAdmin())
	receiver := newPortal(t)
	seed := func(name string, count int) []string {
		src := h.addSource(source.Input{Name: name, Target: receiver.URL()})
		if err := h.app.Sources().SetPaused(context.Background(), src.ID, true, source.Actor{}); err != nil {
			t.Fatal(err)
		}
		var ids []string
		for i := 0; i < count; i++ {
			ack := h.post("/in/"+name, nil, nil)
			ids = append(ids, fmt.Sprint(h.event(name, ack.EventID).ID))
		}
		return ids
	}
	rows := seed("orders", 4)
	other := seed("archive", 1)[0]
	a := h.loggedIn()
	_, page := a.get("/queue?source=orders&live=queue")
	requirePageText(t, page, `id="queue-capacity-values"`, `id="select-`+rows[0]+`"`, "Retry 4 pending deliveries for orders")
	if strings.Contains(page, "<!doctype") || strings.Contains(page, `id="select-`+other+`"`) {
		t.Fatal("queue fragment leaked another row or included layout")
	}
	_, page = a.get("/?live=capacity")
	requirePageText(t, page, "Held by queue</dt><dd>5")
	if strings.Contains(page, "orders") || strings.Contains(page, "archive") || strings.Contains(page, "<!doctype") {
		t.Fatal("aggregate fragment included source details or layout")
	}
	form := url.Values{"source": {"orders"}, "delivery": {rows[0], rows[0], rows[1], rows[2], other}}
	resp, page := a.post("/queue/remove", form)
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	requirePageText(t, page, "4 selected deliveries", `name="delivery" value="`+rows[2]+`"`)
	if h.auditActions()["event rejected"] != 0 {
		t.Fatal("preview mutated queue")
	}
	if _, err := h.app.Store().RejectPending(context.Background(), mustRowID(t, rows[2]), "already removed", store.Audit{}); err != nil {
		t.Fatal(err)
	}
	form.Set("confirm", "1")
	for _, result := range []string{"2", "0"} {
		resp, _ = a.post("/queue/remove", form)
		if loc := resp.Header.Get("Location"); resp.StatusCode != 303 || loc != "/queue?removed="+result+"&source=orders" {
			t.Fatalf("bad removal redirect %d %q", resp.StatusCode, loc)
		}
	}
	_, page = a.get("/queue?live=queue")
	requirePageText(t, page, `id="select-`+rows[3]+`"`, `id="select-`+other+`"`)
	if h.auditActions()["event rejected"] != 2 || strings.Contains(page, `id="select-`+rows[1]+`"`) {
		t.Fatal("bulk removal did not apply exactly once")
	}
}

func mustRowID(t *testing.T, value string) int64 {
	t.Helper()
	id, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
