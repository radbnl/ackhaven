package app_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"relay/internal/forward"
	"relay/internal/source"
	"relay/internal/store"
)

func withDebugHosts(hosts ...string) option {
	return withYAML(`debug_allowed_hosts: ["` + strings.Join(hosts, `", "`) + `"]`)
}

func sendForm(host, path string) url.Values {
	return url.Values{"scheme": {"http"}, "host": {host}, "path": {path}, "with_headers": {"1"}, "strip_secrets": {"1"}}
}

func (h *harness) debugLog(id int64) []store.DebugEntry {
	h.t.Helper()
	list, err := h.app.Store().ListDebugLog(context.Background(), id)
	if err != nil {
		h.t.Fatal(err)
	}
	return list
}

// debugSetup gives a delivered event with secrets in its headers.
func debugSetup(t *testing.T, opts ...option) (h *harness, p, dbg *portal, a *adminClient, ev *store.Event) {
	p, dbg = newPortal(t), newPortal(t)
	h = start(t, append([]option{withAdmin(), withDebugHosts(dbg.Host())}, opts...)...)
	h.addSource(source.Input{Name: "shop", Target: p.URL(), VerifyType: "hmac_sha256", VerifyHeader: "X-Sig", VerifyEncoding: "hex", VerifySecret: "afzendergeheim"})
	body := []byte(`{"order":7}`)
	mac := hmac.New(sha256.New, []byte("afzendergeheim"))
	mac.Write(body)
	ack := h.post("/in/shop/orders/7?a=1", http.Header{
		"X-Sig": {hex.EncodeToString(mac.Sum(nil))}, "Authorization": {"Bearer afzender-token"}, "Cookie": {"sessie=abc"},
		"X-Hub-Signature-256": {"sha256=deadbeef"}, "X-Plain": {"gewoon"}, "Content-Type": {"application/json"},
	}, body)
	ev = h.waitStatus("shop", ack.EventID, store.StatusDelivered)
	return h, p, dbg, h.loggedIn(), ev
}

func TestDebug34_SendToAllowedHost(t *testing.T) {
	h, p, dbg, a, ev := debugSetup(t)
	dbg.Respond(func(int, recorded) reply {
		return reply{Status: 201, Body: "ontvangen-door-debug", ContentType: "text/plain"}
	})

	if _, page := a.get(fmt.Sprintf("/events/%d", ev.ID)); !strings.Contains(page, "Send manually to") || !strings.Contains(page, `<option value="`+dbg.Host()+`"`) {
		t.Fatal("event details did not show the allowed hosts")
	}
	resp, page := a.post(fmt.Sprintf("/events/%d/send", ev.ID), sendForm(dbg.Host(), "/inbox?x=1"))
	if resp.StatusCode != 200 {
		t.Fatalf("manual send returned %d", resp.StatusCode)
	}
	got := dbg.WaitFor(1)[0]
	if got.Method != "POST" || got.URI != "/inbox?x=1" || string(got.Body) != `{"order":7}` {
		t.Errorf("debug host received %s %s %q with an unexpected path or query", got.Method, got.URI, got.Body)
	}
	for name, want := range map[string]string{
		"X-Relay-Debug": "true", "X-Relay-Source": "shop", "X-Relay-Event-Id": ev.EventID, "X-Plain": "gewoon",
		"X-Relay-Signature": forward.Sign([]byte(testSecret), ev.EventID, got.Body),
	} {
		if got.Header.Get(name) != want {
			t.Errorf("header %s = %q, expected %q", name, got.Header.Get(name), want)
		}
	}
	for _, want := range []string{"Manual delivery result", "<dd>201</dd>", "ontvangen-door-debug", "Content-Type: text/plain"} {
		if !strings.Contains(page, want) {
			t.Errorf("results page is missing %q", want)
		}
	}

	// With the option the original path and query are appended, and the method can be overridden.
	form := sendForm(dbg.Host(), "/inbox?x=1")
	form.Set("with_path", "1")
	form.Set("method", "PUT")
	a.post(fmt.Sprintf("/events/%d/send", ev.ID), form)
	if got := dbg.WaitFor(2)[1]; got.Method != "PUT" || got.URI != "/inbox/orders/7?x=1&a=1" {
		t.Errorf("with original path: %s %s", got.Method, got.URI)
	}
	// The same through the commandline.
	out, errOut, code := h.cli("send", "--id", strconv.FormatInt(ev.ID, 10), "--to", dbg.URL()+"/cli")
	if code != 0 || !strings.Contains(out, "Status: 201") || !strings.Contains(out, "ontvangen-door-debug") {
		t.Errorf("relay send: code %d, %q, %q", code, out, errOut)
	}
	if dbg.WaitFor(3)[2].URI != "/cli" || p.Count() != 1 {
		t.Errorf("manual send missed the debug host or repeated the primary delivery (%d)", p.Count())
	}
}

func TestDebug35_EventIsUntouched(t *testing.T) {
	p, dbg := newPortal(t), newPortal(t)
	h := start(t, withAdmin(), withDebugHosts(dbg.Host()))
	h.addSource(source.Input{Name: "shop", Target: p.URL()})
	a := h.loggedIn()
	p.SetStatus(500, "stuk")
	pend := h.post("/in/shop", nil, []byte("wacht"))
	h.waitAttempts("shop", pend.EventID, 1)

	for _, id := range []string{pend.EventID} {
		before := h.event("shop", id)
		dbg.SetStatus(500, "debug faalt")
		a.post(fmt.Sprintf("/events/%d/send", before.ID), sendForm(dbg.Host(), "/x"))
		dbg.SetStatus(200, "ok")
		a.post(fmt.Sprintf("/events/%d/send", before.ID), sendForm(dbg.Host(), "/x"))
		h.cli("send", "--id", strconv.FormatInt(before.ID, 10), "--to", dbg.URL()+"/x")
		dbg.WaitFor(3)
		after := h.event("shop", id)
		if after.Status != before.Status || after.Attempts != before.Attempts || after.LastError != before.LastError ||
			after.NextAttemptAt != before.NextAttemptAt || after.DeliveredAt != before.DeliveredAt {
			t.Errorf("manual send modified the event:\nbefore %+v\nafter  %+v", before, after)
		}
		if before.Status != store.StatusPending || before.Attempts != 1 || before.LastError != "HTTP 500: stuk" {
			t.Errorf("unexpected initial state: %+v", before)
		}
	}
	if p.Count() != 1 {
		t.Fatalf("primary received %d requests after manual send", p.Count())
	}
}

func TestDebug36_OtherHostsAreRefused(t *testing.T) {
	h, _, dbg, a, ev := debugSetup(t)
	other := newPortal(t) // same host, different port
	id := strconv.FormatInt(ev.ID, 10)
	host := strings.Split(dbg.Host(), ":")[0]

	refused := []string{
		other.URL() + "/x",
		"http://" + host + "/x",
		"http://evil.example.nl/x",
		"http://gebruiker@" + dbg.Host() + "/x",
		"http://gebruiker:wachtwoord@" + dbg.Host() + "/x",
		"http://" + dbg.Host() + "@" + other.Host() + "/x",
		"http://" + dbg.Host() + "%2F@" + other.Host() + "/x",
		"ftp://" + dbg.Host() + "/x",
		"//" + dbg.Host() + "/x",
		dbg.Host() + "/x",
		"http://" + dbg.Host() + ".evil.example.nl/x",
	}
	for _, to := range refused {
		if out, errOut, code := h.cli("send", "--id", id, "--to", to); code != 1 || !strings.Contains(errOut, "not sent") {
			t.Errorf("relay send --to %s: code %d, %q %q", to, code, out, errOut)
		}
	}
	for _, f := range []url.Values{sendForm(other.Host(), "/x"), sendForm("evil.example.nl", "/x"), sendForm("gebruiker@"+dbg.Host(), "/x"), sendForm(dbg.Host(), "@"+other.Host()+"/x")} {
		resp, page := a.post(fmt.Sprintf("/events/%d/send", ev.ID), f)
		if f.Get("host") == dbg.Host() {
			continue // this one is a path on the allowed host; checked below
		}
		if resp.StatusCode != 400 || !strings.Contains(page, "Not sent") {
			t.Errorf("form with host %q: status %d", f.Get("host"), resp.StatusCode)
		}
	}

	// A redirect from the allowed host is shown, not followed.
	dbg.Respond(func(int, recorded) reply { return reply{Status: 302, Location: other.URL() + "/gestolen"} })
	resp, page := a.post(fmt.Sprintf("/events/%d/send", ev.ID), sendForm(dbg.Host(), "/redirect"))
	if resp.StatusCode != 200 || !strings.Contains(page, "<dd>302</dd>") {
		t.Errorf("redirect returned %d, expected to display the 302 response", resp.StatusCode)
	}
	for _, code := range []int{301, 307, 308} {
		dbg.Respond(func(int, recorded) reply { return reply{Status: code, Location: other.URL() + "/gestolen"} })
		h.cli("send", "--id", id, "--to", dbg.URL()+"/redirect")
	}
	if other.Count() != 0 {
		t.Fatalf("unlisted host received %d requests", other.Count())
	}
	if n := len(h.debugLog(ev.ID)); n != dbg.Count() {
		t.Errorf("debug log has %d entries for %d sends, including a refused attempt", n, dbg.Count())
	}
	if h.auditActions()["manual send refused"] < len(refused) {
		t.Errorf("audit log is missing refused attempts: %v", h.auditActions())
	}
}

func TestDebug37_FeatureIsOffWithoutHosts(t *testing.T) {
	p, dbg := newPortal(t), newPortal(t)
	h := start(t, withAdmin())
	h.addSource(source.Input{Name: "shop", Target: p.URL()})
	ack := h.post("/in/shop", nil, []byte("x"))
	ev := h.waitStatus("shop", ack.EventID, store.StatusDelivered)
	a := h.loggedIn()

	_, page := a.get(fmt.Sprintf("/events/%d", ev.ID))
	if strings.Contains(page, "Send manually to") || strings.Contains(page, "/send") {
		t.Error("disabled manual send is visible on the event page")
	}
	if !strings.Contains(page, "Replay event") {
		t.Error("Replay event button is missing")
	}
	if resp, _ := a.post(fmt.Sprintf("/events/%d/send", ev.ID), sendForm(dbg.Host(), "/x")); resp.StatusCode != 404 {
		t.Errorf("route returned %d, expected 404", resp.StatusCode)
	}
	if _, errOut, code := h.cli("send", "--id", strconv.FormatInt(ev.ID, 10), "--to", dbg.URL()+"/x"); code != 1 || !strings.Contains(errOut, "disabled") {
		t.Errorf("relay send with empty host list: code %d, %q", code, errOut)
	}
	if dbg.Count() != 0 {
		t.Fatal("unexpected delivery")
	}
}

func TestDebug38_SenderSecretsAreLeftOutByDefault(t *testing.T) {
	h, _, dbg, a, ev := debugSetup(t)
	secrets := []string{"Authorization", "Cookie", "X-Sig", "X-Hub-Signature-256"}

	a.post(fmt.Sprintf("/events/%d/send", ev.ID), sendForm(dbg.Host(), "/a"))
	got := dbg.WaitFor(1)[0]
	for _, name := range secrets {
		if v := got.Header.Get(name); v != "" {
			t.Errorf("default settings forwarded header %s (%q)", name, v)
		}
	}
	if got.Header.Get("X-Plain") != "gewoon" || got.Header.Get("X-Relay-Signature") == "" {
		t.Error("ordinary headers or the relay signature are missing")
	}

	keep := sendForm(dbg.Host(), "/b")
	keep.Del("strip_secrets")
	a.post(fmt.Sprintf("/events/%d/send", ev.ID), keep)
	got = dbg.WaitFor(2)[1]
	for _, name := range secrets {
		if got.Header.Get(name) == "" {
			t.Errorf("secret stripping disabled: missing header %s", name)
		}
	}
	if got.Header.Get("Authorization") != "Bearer afzender-token" || got.Header.Get("Cookie") != "sessie=abc" {
		t.Errorf("secret stripping disabled: %q %q", got.Header.Get("Authorization"), got.Header.Get("Cookie"))
	}

	id := strconv.FormatInt(ev.ID, 10)
	h.cli("send", "--id", id, "--to", dbg.URL()+"/c")
	h.cli("send", "--id", id, "--to", dbg.URL()+"/d", "--keep-secrets")
	reqs := dbg.WaitFor(4)
	if reqs[2].Header.Get("Authorization") != "" || reqs[3].Header.Get("Authorization") == "" {
		t.Error("relay send --keep-secrets differs from the interface")
	}

	// Without original headers only the relay's own headers go out.
	none := sendForm(dbg.Host(), "/e")
	none.Del("with_headers")
	a.post(fmt.Sprintf("/events/%d/send", ev.ID), none)
	if got := dbg.WaitFor(5)[4]; got.Header.Get("X-Plain") != "" || got.Header.Get("X-Relay-Debug") != "true" {
		t.Errorf("without original headers: %v", got.Header)
	}
}

func TestDebug39_ResponseScriptIsShownAsText(t *testing.T) {
	_, _, dbg, a, ev := debugSetup(t)
	dbg.Respond(func(int, recorded) reply {
		return reply{Status: 200, Body: "<script>alert('antwoord')</script><b>vet</b>", ContentType: "text/html"}
	})
	resp, page := a.post(fmt.Sprintf("/events/%d/send", ev.ID), sendForm(dbg.Host(), "/x"))
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if strings.Contains(page, "<script>alert") || strings.Contains(page, "<b>vet</b>") {
		t.Error("debug response appeared as HTML on the page")
	}
	if !strings.Contains(page, "&lt;script&gt;alert(&#39;antwoord&#39;)&lt;/script&gt;") {
		t.Error("response was not displayed as text")
	}
}

func TestDebug40_EverySendIsLogged(t *testing.T) {
	h, _, dbg, a, ev := debugSetup(t)
	dbg.SetStatus(202, "ok")
	a.post(fmt.Sprintf("/events/%d/send", ev.ID), sendForm(dbg.Host(), "/een?token=GEHEIM-IN-QUERY"))
	h.cli("send", "--id", strconv.FormatInt(ev.ID, 10), "--to", dbg.URL()+"/twee")
	dbg.SetDown(true)
	a.post(fmt.Sprintf("/events/%d/send", ev.ID), sendForm(dbg.Host(), "/drie"))

	logs := h.debugLog(ev.ID)
	if len(logs) != 3 {
		t.Fatalf("debug log has %d entries, expected 3", len(logs))
	}
	if logs[2].StatusCode != 202 || !strings.HasSuffix(logs[2].URL, "/een?token=GEHEIM-IN-QUERY") || logs[1].StatusCode != 202 || logs[0].StatusCode != 0 || logs[0].Error == "" {
		t.Errorf("debug_log: %+v", logs)
	}
	list, _ := h.app.Store().ListAudit(context.Background(), 100)
	var sent, fromCLI int
	for _, e := range list {
		if e.Action == "manually sent" {
			sent++
			if e.IP == "cli" {
				fromCLI++
			}
			if strings.Contains(e.Details, "GEHEIM") || e.Source != "shop" {
				t.Errorf("auditregel: %+v", e)
			}
		}
	}
	if sent != 3 || fromCLI != 1 {
		t.Fatalf("audit log: %d sends, %d from the CLI, expected 3 and 1", sent, fromCLI)
	}
	if _, page := a.get(fmt.Sprintf("/events/%d", ev.ID)); strings.Count(page, "/een?token=") < 1 || !strings.Contains(page, "Manual deliveries") {
		t.Error("event details are missing earlier manual sends")
	}
}
