package app_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"relay/internal/forward"
	"relay/internal/source"
	"relay/internal/store"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func jsonHeader() http.Header { return http.Header{"Content-Type": {"application/json"}} }

func TestRelay01_PostIsStoredAndDelivered(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL() + "/api/hooks/"})

	body := []byte("{\"order\":42,\"note\":\"café <b>\\u0000\"}\x00\xff")
	header := http.Header{
		"Content-Type": {"application/json"},
		"X-Custom":     {"abc"},
		"User-Agent":   {"WooCommerce/9.0"},
	}
	a := h.post("/in/shop/orders/created?x=1&y=two%20words&x=3", header, body)
	if a.Duplicate {
		t.Fatal("first delivery reported as a duplicate")
	}
	if len(a.EventID) != 32 {
		t.Fatalf("event_id %q is not 16 bytes encoded as hex", a.EventID)
	}

	ev := h.event("shop", a.EventID)
	if ev.Method != "POST" || ev.Path != "/orders/created" || ev.Query != "x=1&y=two%20words&x=3" {
		t.Fatalf("stored method %q path %q query %q", ev.Method, ev.Path, ev.Query)
	}
	if !bytes.Equal(ev.Body, body) {
		t.Fatalf("stored body differs: %q", ev.Body)
	}
	if ev.Headers["content-type"] != "application/json" || ev.Headers["x-custom"] != "abc" {
		t.Fatalf("stored headers: %v", ev.Headers)
	}
	if ev.ReceivedAt != h.clock.Now().Unix() {
		t.Fatalf("received_at %d, expected %d", ev.ReceivedAt, h.clock.Now().Unix())
	}

	got := p.WaitFor(1)[0]
	if got.Method != "POST" {
		t.Errorf("methode %q", got.Method)
	}
	if want := "/api/hooks/orders/created?x=1&y=two%20words&x=3"; got.URI != want {
		t.Errorf("request-target %q, expected %q", got.URI, want)
	}
	if !bytes.Equal(got.Body, body) {
		t.Errorf("body differs: %q", got.Body)
	}
	if got.Host != p.Host() {
		t.Errorf("Host %q, expected destination %q", got.Host, p.Host())
	}
	for name, want := range map[string]string{
		"Content-Type":        "application/json",
		"X-Custom":            "abc",
		"User-Agent":          "WooCommerce/9.0",
		"X-Relay-Source":      "shop",
		"X-Relay-Event-Id":    a.EventID,
		"X-Relay-Attempt":     "1",
		"X-Relay-Received-At": h.clock.Now().UTC().Format(time.RFC3339),
		"X-Relay-Signature":   forward.Sign([]byte(testSecret), a.EventID, body),
	} {
		if got.Header.Get(name) != want {
			t.Errorf("header %s = %q, expected %q", name, got.Header.Get(name), want)
		}
	}
	for _, name := range []string{"Accept-Encoding", "X-Relay-Mirror", "X-Relay-Debug"} {
		if v, ok := got.Header[name]; ok {
			t.Errorf("header %s should have been removed (got %q)", name, v)
		}
	}

	ev = h.waitStatus("shop", a.EventID, store.StatusDelivered)
	if ev.Attempts != 1 || ev.DeliveredAt != h.clock.Now().Unix() || ev.LastError != "" {
		t.Fatalf("after delivery: attempts %d, delivered_at %d, last_error %q", ev.Attempts, ev.DeliveredAt, ev.LastError)
	}
}

func TestRelay02_SignatureIsStableAcrossAttempts(t *testing.T) {
	p := newPortal(t)
	p.Respond(func(n int, _ recorded) reply {
		if n == 1 {
			return reply{Status: 500, Body: "even niet"}
		}
		return reply{Status: 200}
	})
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	body := []byte(`{"a":1}`)
	a := h.post("/in/shop", jsonHeader(), body)
	h.waitAttempts("shop", a.EventID, 1)
	h.clock.Advance(61 * time.Second)
	reqs := p.WaitFor(2)

	mac := hmac.New(sha256.New, []byte(testSecret))
	mac.Write([]byte(a.EventID + "."))
	mac.Write(body)
	want := hex.EncodeToString(mac.Sum(nil))
	for i, r := range reqs[:2] {
		if got := r.Header.Get("X-Relay-Signature"); got != want {
			t.Errorf("attempt %d: signature %q, expected %q", i+1, got, want)
		}
		if got := r.Header.Get("X-Relay-Attempt"); got != strconv.Itoa(i+1) {
			t.Errorf("attempt %d: X-Relay-Attempt %q", i+1, got)
		}
		if got := r.Header.Get("X-Relay-Event-Id"); got != a.EventID {
			t.Errorf("attempt %d: X-Relay-Event-Id %q", i+1, got)
		}
		if got := r.Header.Get("X-Relay-Received-At"); got != reqs[0].Header.Get("X-Relay-Received-At") {
			t.Errorf("attempt %d: X-Relay-Received-At changed to %q", i+1, got)
		}
	}
	h.waitStatus("shop", a.EventID, store.StatusDelivered)
}

func TestRelay03_DuplicateIDIsStoredOnce(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{Name: "woo", Target: p.URL(), IDHeader: "X-WC-Webhook-Delivery-ID"})

	header := http.Header{"X-Wc-Webhook-Delivery-Id": {"delivery-123"}}
	first := h.post("/in/woo", header, []byte("een"))
	if first.Duplicate || first.EventID != "delivery-123" {
		t.Fatalf("eerste: %+v", first)
	}
	second := h.post("/in/woo", header, []byte("een, opnieuw verstuurd"))
	if !second.Duplicate || second.EventID != "delivery-123" {
		t.Fatalf("tweede: %+v", second)
	}
	if n := len(h.events("woo")); n != 1 {
		t.Fatalf("stored %d rows, expected 1", n)
	}
	if got := h.event("woo", "delivery-123").Body; string(got) != "een" {
		t.Fatalf("expected to retain the first body, got %q", got)
	}

	// A later event on the same source closes the question: everything
	// before it has been handled by then.
	other := h.post("/in/woo", http.Header{"X-Wc-Webhook-Delivery-Id": {"delivery-124"}}, []byte("twee"))
	h.waitStatus("woo", other.EventID, store.StatusDelivered)
	reqs := p.Requests()
	if len(reqs) != 2 || string(reqs[0].Body) != "een" || string(reqs[1].Body) != "twee" {
		t.Fatalf("destination received %d requests, expected exactly the first and second events", len(reqs))
	}
}

func TestRelay04_OfflineStaysPendingThenDelivers(t *testing.T) {
	p := newPortal(t)
	p.SetDown(true)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	a := h.post("/in/shop", jsonHeader(), []byte(`{"n":1}`))
	ev := h.waitAttempts("shop", a.EventID, 1)
	if ev.Status != store.StatusPending || ev.LastError == "" {
		t.Fatalf("during outage: status %q, last_error %q", ev.Status, ev.LastError)
	}
	if ev.NextAttemptAt != h.clock.Now().Unix()+60 {
		t.Fatalf("next_attempt_at %d, expected now+60", ev.NextAttemptAt)
	}
	if p.Count() != 0 {
		t.Fatal("offline destination received a request")
	}

	p.SetDown(false)
	never(t, "retry before the scheduled time", func() bool { return p.Count() > 0 })
	h.clock.Advance(60 * time.Second)
	ev = h.waitStatus("shop", a.EventID, store.StatusDelivered)
	if ev.Attempts != 2 || p.Count() != 1 {
		t.Fatalf("after recovery: %d attempts, %d requests at destination", ev.Attempts, p.Count())
	}
}

func TestRelay05_RejectStatusIsFinal(t *testing.T) {
	p := newPortal(t)
	p.SetStatus(401, "geen toegang")
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	a := h.post("/in/shop", jsonHeader(), []byte(`{"n":1}`))
	ev := h.waitStatus("shop", a.EventID, store.StatusRejected)
	if ev.Attempts != 1 || !strings.Contains(ev.LastError, "HTTP 401") || !strings.Contains(ev.LastError, "geen toegang") {
		t.Fatalf("rejected event: %d attempts, last_error %q", ev.Attempts, ev.LastError)
	}

	p.SetStatus(200, "")
	h.clock.Advance(3 * time.Hour)
	next := h.post("/in/shop", jsonHeader(), []byte(`{"n":2}`))
	h.waitStatus("shop", next.EventID, store.StatusDelivered)
	if p.Count() != 2 {
		t.Fatalf("destination received %d requests after rejection", p.Count())
	}
	if ev := h.event("shop", a.EventID); ev.Status != store.StatusRejected || ev.Attempts != 1 {
		t.Fatalf("rejected event changed: %q, %d attempts", ev.Status, ev.Attempts)
	}
}

func TestRelay06_ServerErrorRetriesWithBackoff(t *testing.T) {
	p := newPortal(t)
	p.Respond(func(n int, _ recorded) reply {
		if n <= 2 {
			return reply{Status: 500, Body: "database kapot"}
		}
		return reply{Status: 200}
	})
	h := start(t) // backoff: [60s, 300s]
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	t0 := h.clock.Now().Unix()
	a := h.post("/in/shop", jsonHeader(), []byte(`{"n":1}`))
	ev := h.waitAttempts("shop", a.EventID, 1)
	if ev.Status != store.StatusPending || ev.NextAttemptAt != t0+60 || ev.LastError != "HTTP 500: database kapot" {
		t.Fatalf("after attempt 1: status %q, next_attempt_at %d (expected %d), last_error %q", ev.Status, ev.NextAttemptAt, t0+60, ev.LastError)
	}

	h.clock.Advance(59 * time.Second)
	never(t, "second attempt before first backoff elapsed", func() bool { return p.Count() > 1 })
	h.clock.Advance(1 * time.Second)
	p.WaitFor(2)
	ev = h.waitAttempts("shop", a.EventID, 2)
	if ev.NextAttemptAt != t0+60+300 {
		t.Fatalf("after attempt 2: next_attempt_at %d, expected %d", ev.NextAttemptAt, t0+60+300)
	}

	h.clock.Advance(299 * time.Second)
	never(t, "third attempt before second backoff elapsed", func() bool { return p.Count() > 2 })
	h.clock.Advance(1 * time.Second)
	ev = h.waitStatus("shop", a.EventID, store.StatusDelivered)
	if ev.Attempts != 3 {
		t.Fatalf("delivered after %d attempts, expected 3", ev.Attempts)
	}
	for i, r := range p.Requests() {
		if got := r.Header.Get("X-Relay-Attempt"); got != strconv.Itoa(i+1) {
			t.Errorf("request %d: X-Relay-Attempt %q", i+1, got)
		}
	}
}

func TestRelay07_OrderIsKeptAcrossAnOutage(t *testing.T) {
	p := newPortal(t)
	p.SetDown(true)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	var ids []string
	for i := 1; i <= 5; i++ {
		ids = append(ids, h.post("/in/shop", nil, []byte(strconv.Itoa(i))).EventID)
	}
	h.waitAttempts("shop", ids[0], 1)
	if refused := p.Refused(); refused != 1 {
		t.Fatalf("outage opened %d connections, expected only the head of the queue", refused)
	}

	// Back up, but with one hiccup on the third event.
	var hiccupDone atomic.Bool
	p.Respond(func(_ int, r recorded) reply {
		if string(r.Body) == "3" && hiccupDone.CompareAndSwap(false, true) {
			return reply{Status: 503}
		}
		return reply{Status: 200}
	})
	p.SetDown(false)
	h.clock.Advance(60 * time.Second)
	h.waitAttempts("shop", ids[2], 1)
	never(t, "event 4 overtook event 3", func() bool { return p.Count() > 3 })
	h.clock.Advance(60 * time.Second)
	h.waitStatus("shop", ids[4], store.StatusDelivered)

	var order []string
	for _, r := range p.Requests() {
		order = append(order, string(r.Body))
	}
	if got, want := strings.Join(order, ","), "1,2,3,3,4,5"; got != want {
		t.Fatalf("destination order %s, expected %s", got, want)
	}
}

func TestRelay08_SlowSourceDoesNotBlockAnother(t *testing.T) {
	slow, fast := newPortal(t), newPortal(t)
	slow.Block()
	defer slow.Release()
	h := start(t)
	h.addSource(source.Input{Name: "traag", Target: slow.URL()})
	h.addSource(source.Input{Name: "snel", Target: fast.URL()})

	a := h.post("/in/traag", nil, []byte("a"))
	slow.WaitFor(1) // the attempt for "traag" is now hanging in the target

	for i := 0; i < 3; i++ {
		b := h.post("/in/snel", nil, []byte("b"))
		h.waitStatus("snel", b.EventID, store.StatusDelivered)
	}
	if ev := h.event("traag", a.EventID); ev.Status != store.StatusPending || ev.Attempts != 0 {
		t.Fatalf("slow delivery should still be in progress: %q, %d attempts", ev.Status, ev.Attempts)
	}
	slow.Release()
	h.waitStatus("traag", a.EventID, store.StatusDelivered)
}

func TestRelay09_OtherMethodsAndFixedResponse(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{
		Name: "vast", Target: p.URL() + "/hook",
		ResponseStatus: "202", ResponseBody: "TRUE", ResponseContentType: "text/plain",
		IDHeader: "X-Id",
	})

	type call struct {
		method, path, body string
	}
	calls := []call{
		{"GET", "/in/vast/ping?challenge=abc", ""},
		{"PUT", "/in/vast/items/7", `{"put":true}`},
		{"PATCH", "/in/vast/items/7?partial=1", `{"patch":true}`},
		{"DELETE", "/in/vast/items/7", `{"reason":"x"}`},
	}
	for i, c := range calls {
		var body []byte
		if c.body != "" {
			body = []byte(c.body)
		}
		resp, got := h.send(c.method, c.path, http.Header{"X-Id": {fmt.Sprintf("id-%d", i)}}, body)
		if resp.StatusCode != 202 || string(got) != "TRUE" || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/plain") {
			t.Fatalf("%s: status %d, body %q, type %q, expected fixed response", c.method, resp.StatusCode, got, resp.Header.Get("Content-Type"))
		}
	}
	// A duplicate gets the very same fixed answer: that is what the sender expects.
	resp, got := h.send("PUT", "/in/vast/items/7", http.Header{"X-Id": {"id-1"}}, []byte(`{"put":true}`))
	if resp.StatusCode != 202 || string(got) != "TRUE" {
		t.Fatalf("dubbele: status %d, body %q", resp.StatusCode, got)
	}

	reqs := p.WaitFor(4)
	wantURI := []string{"/hook/ping?challenge=abc", "/hook/items/7", "/hook/items/7?partial=1", "/hook/items/7"}
	for i, c := range calls {
		if reqs[i].Method != c.method || reqs[i].URI != wantURI[i] || string(reqs[i].Body) != c.body {
			t.Errorf("request %d: %s %s %q, expected %s %s %q", i+1, reqs[i].Method, reqs[i].URI, reqs[i].Body, c.method, wantURI[i], c.body)
		}
	}
	h.waitStatus("vast", "id-3", store.StatusDelivered)
	if p.Count() != 4 {
		t.Fatalf("destination received %d requests, expected 4 excluding duplicate", p.Count())
	}
}

func TestRelay10_Passthrough(t *testing.T) {
	p := newPortal(t)
	p.Respond(func(int, recorded) reply {
		return reply{Status: 201, Body: "<made id=\"7\"/>", ContentType: "application/xml"}
	})
	gone := newPortal(t)
	goneURL := gone.URL()
	gone.srv.Close()

	h := start(t)
	h.addSource(source.Input{Name: "api", Target: p.URL() + "/v1", Mode: "passthrough"})
	h.addSource(source.Input{Name: "weg", Target: goneURL, Mode: "passthrough"})

	body := []byte(`{"name":"x"}`)
	resp, got := h.send("POST", "/in/api/items?expand=1", jsonHeader(), body)
	if resp.StatusCode != 201 || string(got) != "<made id=\"7\"/>" || resp.Header.Get("Content-Type") != "application/xml" {
		t.Fatalf("passthrough: status %d, type %q, body %q", resp.StatusCode, resp.Header.Get("Content-Type"), got)
	}
	reqs := p.Requests()
	if len(reqs) != 1 || reqs[0].Method != "POST" || reqs[0].URI != "/v1/items?expand=1" || !bytes.Equal(reqs[0].Body, body) {
		t.Fatalf("destination received %+v", reqs)
	}
	id := reqs[0].Header.Get("X-Relay-Event-Id")
	if id == "" || reqs[0].Header.Get("X-Relay-Signature") != forward.Sign([]byte(testSecret), id, body) || reqs[0].Header.Get("X-Relay-Attempt") != "1" {
		t.Fatalf("passthrough is missing valid X-Relay headers: %v", reqs[0].Header)
	}
	if n := len(h.events("api")); n != 0 {
		t.Fatalf("passthrough stored %d events", n)
	}

	resp, got = h.send("POST", "/in/weg/items", jsonHeader(), body)
	if resp.StatusCode != 502 || strings.TrimSpace(string(got)) != `{"error":"upstream unavailable"}` {
		t.Fatalf("destination offline: status %d, body %q", resp.StatusCode, got)
	}
}

func TestRelay11_PathTraversalIsRejected(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL() + "/hooks"})
	h.addSource(source.Input{Name: "pass", Target: p.URL() + "/hooks", Mode: "passthrough"})

	bad := []string{
		"/../admin",
		"/a/../../admin",
		"/..",
		"/%2e%2e/admin",
		"/%2E%2e/admin",
		"/.%2e/admin",
		"/a/%2e%2e%2fadmin",
		"/%252e%252e/admin",
		"/a//b",
		"//b",
		"/a%2f%2fb",
		`/a\b`,
		"/a%5cb",
		"/a%5Cb",
		"/a%00b",
		"/a%20b",
		"/a;b",
		"/a%3Fb",
		"/caf%C3%A9",
		"/a..b",
	}
	for _, name := range []string{"shop", "pass"} {
		for _, sub := range bad {
			for _, method := range []string{"POST", "GET"} {
				if code := h.raw(method, "/in/"+name+sub); code != 400 {
					t.Errorf("%s /in/%s%s: status %d, expected 400", method, name, sub, code)
				}
			}
		}
	}
	if p.Count() != 0 {
		t.Fatalf("destination received %d requests", p.Count())
	}
	if n := len(h.events("")); n != 0 {
		t.Fatalf("stored %d events", n)
	}

	// Control: an ordinary path, with characters from the allowed set, passes.
	if code := h.raw("POST", "/in/shop/v1.0/order_7~a@b:c+d,e=f/x%2Fy"); code != 200 {
		t.Fatalf("valid path refused with %d", code)
	}
	if got := p.WaitFor(1)[0].URI; got != "/hooks/v1.0/order_7~a@b:c+d,e=f/x%2Fy" {
		t.Fatalf("forwarded path changed: %q", got)
	}
}

func TestRelay12_SenderRelayHeadersAreDropped(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	body := []byte(`{"n":1}`)
	a := h.post("/in/shop", http.Header{
		"X-Relay-Signature": {"vervalst"},
		"X-Relay-Event-Id":  {"kwaad"},
		"X-Relay-Attempt":   {"99"},
		"X-Relay-Source":    {"andere-bron"},
		"X-Relay-Mirror":    {"true"},
		"X-Relay-Debug":     {"true"},
		"X-Relay-Whatever":  {"x"},
		"X-Forwarded-For":   {"203.0.113.9"},
		"X-Real-Ip":         {"203.0.113.9"},
		"Cf-Connecting-Ip":  {"203.0.113.9"},
		"True-Client-Ip":    {"203.0.113.9"},
		"Cdn-Loop":          {"cloudflare"},
		"X-Keep":            {"blijft"},
	}, body)

	got := p.WaitFor(1)[0]
	want := map[string]string{
		"X-Relay-Signature": forward.Sign([]byte(testSecret), a.EventID, body),
		"X-Relay-Event-Id":  a.EventID,
		"X-Relay-Attempt":   "1",
		"X-Relay-Source":    "shop",
		"X-Keep":            "blijft",
	}
	for name, v := range want {
		if got.Header.Get(name) != v {
			t.Errorf("header %s = %q, expected %q", name, got.Header.Get(name), v)
		}
	}
	for _, name := range []string{"X-Relay-Mirror", "X-Relay-Debug", "X-Relay-Whatever", "X-Forwarded-For", "X-Real-Ip", "Cf-Connecting-Ip", "True-Client-Ip", "Cdn-Loop"} {
		if v, ok := got.Header[name]; ok {
			t.Errorf("forwarded header %s (%q)", name, v)
		}
	}
	for name := range h.event("shop", a.EventID).Headers {
		if name == "x-relay-client-ip" {
			continue // set by the relay itself; TestRelay_ClientIP covers it
		}
		if strings.HasPrefix(name, "x-relay-") {
			t.Errorf("stored reserved sender header %s", name)
		}
	}
}

func TestRelay13_BodyOverLimitIs413(t *testing.T) {
	p := newPortal(t)
	h := start(t, withMaxBody(1024))
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	exact := bytes.Repeat([]byte("a"), 1024)
	if resp, b := h.send("POST", "/in/shop", nil, exact); resp.StatusCode != 200 {
		t.Fatalf("exact body limit: status %d (%s)", resp.StatusCode, b)
	}
	over := bytes.Repeat([]byte("b"), 1025)
	if resp, _ := h.send("POST", "/in/shop", nil, over); resp.StatusCode != 413 {
		t.Fatalf("one byte over with Content-Length: status %d", resp.StatusCode)
	}
	// Without Content-Length (chunked) the limit has to be found while reading.
	req, err := http.NewRequest("POST", h.url("/in/shop"), io.NopCloser(bytes.NewReader(over)))
	if err != nil {
		t.Fatal(err)
	}
	if resp, _ := h.do(req); resp.StatusCode != 413 {
		t.Fatalf("one byte over with chunked transfer: status %d", resp.StatusCode)
	}
	if n := len(h.events("shop")); n != 1 {
		t.Fatalf("stored %d events, expected only the 1024-byte event", n)
	}
	p.WaitFor(1)
	never(t, "oversize body reached the destination", func() bool { return p.Count() > 1 })
}

func TestRelay14_Verify(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	const secret = "s3cr3t-van-de-afzender"
	body := []byte(`{"order":1}`)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	sum := mac.Sum(nil)
	hexSig, b64Sig := hex.EncodeToString(sum), base64.StdEncoding.EncodeToString(sum)
	wrongMac := hmac.New(sha256.New, []byte("ander-geheim"))
	wrongMac.Write(body)
	wrongHex := hex.EncodeToString(wrongMac.Sum(nil))
	wrongB64 := base64.StdEncoding.EncodeToString(wrongMac.Sum(nil))

	cases := []struct {
		name   string
		in     source.Input
		header string
		good   []string
		bad    []string
	}{
		{
			name:   "hex",
			in:     source.Input{VerifyType: "hmac_sha256", VerifyHeader: "X-Sig", VerifyEncoding: "hex"},
			header: "X-Sig",
			good:   []string{hexSig, strings.ToUpper(hexSig)},
			bad:    []string{wrongHex, "sha256=" + hexSig, b64Sig, "", "zz"},
		},
		{
			name:   "hexprefix",
			in:     source.Input{VerifyType: "hmac_sha256", VerifyHeader: "X-Hub-Signature-256", VerifyEncoding: "hex", VerifyPrefix: "sha256="},
			header: "X-Hub-Signature-256",
			good:   []string{"sha256=" + hexSig},
			bad:    []string{hexSig, "sha256=" + wrongHex, "sha1=" + hexSig, "sha256="},
		},
		{
			name:   "b64",
			in:     source.Input{VerifyType: "hmac_sha256", VerifyHeader: "X-WC-Webhook-Signature", VerifyEncoding: "base64"},
			header: "X-WC-Webhook-Signature",
			good:   []string{b64Sig},
			bad:    []string{wrongB64, hexSig, "v1=" + b64Sig, ""},
		},
		{
			name:   "b64prefix",
			in:     source.Input{VerifyType: "hmac_sha256", VerifyHeader: "X-Signature", VerifyEncoding: "base64", VerifyPrefix: "v1="},
			header: "X-Signature",
			good:   []string{"v1=" + b64Sig},
			bad:    []string{b64Sig, "v1=" + wrongB64, "v2=" + b64Sig},
		},
		{
			name:   "token",
			in:     source.Input{VerifyType: "token", VerifyHeader: "X-Gitlab-Token"},
			header: "X-Gitlab-Token",
			good:   []string{secret},
			bad:    []string{"ander-geheim", secret + "x", secret[:len(secret)-1], ""},
		},
		{
			name:   "tokenprefix",
			in:     source.Input{VerifyType: "token", VerifyHeader: "Authorization", VerifyPrefix: "Bearer "},
			header: "Authorization",
			good:   []string{"Bearer " + secret},
			bad:    []string{secret, "Bearer ander-geheim", "Basic " + secret},
		},
	}
	accepted := 0
	for _, c := range cases {
		in := c.in
		in.Name, in.Target, in.VerifySecret = c.name, p.URL(), secret
		h.addSource(in)
		for _, v := range c.good {
			resp, b := h.send("POST", "/in/"+c.name, http.Header{c.header: {v}}, body)
			if resp.StatusCode != 200 {
				t.Errorf("%s: valid value %q refused with %d (%s)", c.name, v, resp.StatusCode, b)
				continue
			}
			accepted++
		}
		for _, v := range c.bad {
			hdr := http.Header{}
			if v != "" {
				hdr[c.header] = []string{v}
			}
			if resp, _ := h.send("POST", "/in/"+c.name, hdr, body); resp.StatusCode != 401 {
				t.Errorf("%s: invalid value %q returned %d, expected 401", c.name, v, resp.StatusCode)
			}
		}
		// A valid signature over a different body must fail too.
		if c.in.VerifyType == "hmac_sha256" {
			if resp, _ := h.send("POST", "/in/"+c.name, http.Header{c.header: {c.good[0]}}, []byte(`{"order":2}`)); resp.StatusCode != 401 {
				t.Errorf("%s: signature for different body returned %d", c.name, resp.StatusCode)
			}
		}
		if n := len(h.events(c.name)); n != len(c.good) {
			t.Errorf("%s: stored %d events, expected %d after excluding refused requests", c.name, n, len(c.good))
		}
	}
	p.WaitFor(accepted)
	never(t, "refused request reached the destination", func() bool { return p.Count() > accepted })

	// For a token source the header value is the secret itself: it is neither
	// stored nor passed on.
	for _, name := range []string{"token", "tokenprefix"} {
		for _, ev := range h.events(name) {
			for header, value := range ev.Headers {
				if strings.Contains(value, secret) {
					t.Errorf("%s: stored header %s contains the token", name, header)
				}
			}
		}
	}
	for _, r := range p.Requests() {
		if r.Header.Get("X-Relay-Source") == "token" && r.Header.Get("X-Gitlab-Token") != "" {
			t.Error("token forwarded to destination")
		}
	}
}

func TestRelay15_PendingEventsSurviveRestart(t *testing.T) {
	p := newPortal(t)
	p.SetDown(true)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	var ids []string
	for i := 1; i <= 3; i++ {
		ids = append(ids, h.post("/in/shop", nil, []byte(strconv.Itoa(i))).EventID)
	}
	h.waitAttempts("shop", ids[0], 1)

	h.restart()
	for _, id := range ids {
		if ev := h.event("shop", id); ev.Status != store.StatusPending {
			t.Fatalf("after restart: event %s has status %q", id, ev.Status)
		}
	}
	never(t, "early delivery immediately after restart", func() bool { return p.Refused() > 1 })

	p.SetDown(false)
	h.clock.Advance(60 * time.Second)
	for _, id := range ids {
		h.waitStatus("shop", id, store.StatusDelivered)
	}
	var order []string
	for _, r := range p.Requests() {
		order = append(order, string(r.Body))
	}
	if got := strings.Join(order, ","); got != "1,2,3" {
		t.Fatalf("delivery order after restart: %s", got)
	}
}

func TestRelay16_HealthIgnoresTarget(t *testing.T) {
	p := newPortal(t)
	p.SetDown(true)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	a := h.post("/in/shop", nil, []byte("x"))
	h.waitAttempts("shop", a.EventID, 1)
	h.clock.Advance(30 * time.Second)

	resp, b := h.send("GET", "/health", nil, nil)
	var body struct {
		OK        bool  `json:"ok"`
		Pending   int64 `json:"pending"`
		OldestAge int64 `json:"oldest_age_seconds"`
	}
	if err := json.Unmarshal(b, &body); err != nil {
		t.Fatalf("/health response is not JSON: %s", b)
	}
	if resp.StatusCode != 200 || !body.OK || body.Pending != 1 || body.OldestAge != 30 {
		t.Fatalf("/health: status %d, %s", resp.StatusCode, b)
	}
}

func TestRelay16b_HealthReportsLowDiskSpace(t *testing.T) {
	h := start(t, withDiskFree(func(string) (uint64, error) { return 150 << 20, nil }))
	resp, b := h.send("GET", "/health", nil, nil)
	if resp.StatusCode != 503 || !strings.Contains(string(b), `"ok":false`) {
		t.Fatalf("/health with 150 MB free: status %d, %s", resp.StatusCode, b)
	}
}

func TestRelay17_ReplayDeliversAgain(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})

	body := []byte(`{"n":1}`)
	a := h.post("/in/shop", jsonHeader(), body)
	ev := h.waitStatus("shop", a.EventID, store.StatusDelivered)

	// The command runs like a separate process: own database handles and no
	// signal to the running relay, which finds the row by itself.
	out, errOut, code := h.cli("replay", "--id", strconv.FormatInt(ev.ID, 10))
	if code != 0 || !strings.Contains(out, "1 event requeued") {
		t.Fatalf("replay: code %d, output %q, error %q", code, out, errOut)
	}
	reqs := p.WaitFor(2)
	for _, name := range []string{"X-Relay-Event-Id", "X-Relay-Signature", "X-Relay-Received-At"} {
		if reqs[0].Header.Get(name) != reqs[1].Header.Get(name) {
			t.Errorf("%s changed on replay: %q and %q", name, reqs[0].Header.Get(name), reqs[1].Header.Get(name))
		}
	}
	if !bytes.Equal(reqs[1].Body, body) || reqs[1].Header.Get("X-Relay-Attempt") != "1" {
		t.Errorf("replay: body %q, attempt %q", reqs[1].Body, reqs[1].Header.Get("X-Relay-Attempt"))
	}
	ev = h.waitStatus("shop", a.EventID, store.StatusDelivered)
	if ev.Attempts != 1 {
		t.Fatalf("after replay: %d attempts, expected 1", ev.Attempts)
	}
	if n := len(h.events("shop")); n != 1 {
		t.Fatalf("replay created an additional row (%d rows)", n)
	}
}

// The sender's address is passed on in a header the relay sets itself. A
// forwarded address is only believed from a trusted proxy.
func TestRelay_ClientIP(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	h.addSource(source.Input{Name: "shop", Target: p.URL()})
	a := h.post("/in/shop", http.Header{"Cf-Connecting-Ip": {"203.0.113.9"}, "X-Forwarded-For": {"203.0.113.9"}, "X-Relay-Client-Ip": {"198.51.100.1"}}, []byte("x"))
	got := p.WaitFor(1)[0]
	if ip := got.Header.Get("X-Relay-Client-Ip"); ip != "127.0.0.1" {
		t.Fatalf("without trusted_proxies: X-Relay-Client-Ip = %q, expected peer address", ip)
	}
	if h.event("shop", a.EventID).Headers["x-relay-client-ip"] != "127.0.0.1" {
		t.Fatal("event is missing the client address")
	}

	trusted := start(t, withYAML(`trusted_proxies: ["127.0.0.0/8", "10.0.0.0/8"]`))
	trusted.addSource(source.Input{Name: "shop", Target: p.URL()})
	trusted.post("/in/shop", http.Header{"Cf-Connecting-Ip": {"203.0.113.9"}}, []byte("cf"))
	trusted.post("/in/shop", http.Header{"X-Forwarded-For": {"198.51.100.7, 203.0.113.50, 10.1.2.3"}}, []byte("xff"))
	trusted.post("/in/shop", http.Header{"X-Forwarded-For": {"geen-adres"}}, []byte("kapot"))
	reqs := p.WaitFor(4)
	for i, want := range []string{"203.0.113.9", "203.0.113.50", "127.0.0.1"} {
		if ip := reqs[i+1].Header.Get("X-Relay-Client-Ip"); ip != want {
			t.Errorf("request %q: X-Relay-Client-Ip = %q, expected %q", reqs[i+1].Body, ip, want)
		}
	}
	for _, r := range reqs {
		if r.Header.Get("Cf-Connecting-Ip") != "" || r.Header.Get("X-Forwarded-For") != "" {
			t.Error("forwarded the proxy's own headers")
		}
	}
}
