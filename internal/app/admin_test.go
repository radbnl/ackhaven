package app_test

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"relay/internal/admin"
	"relay/internal/source"
	"relay/internal/store"
)

const adminPassword = "beheer-wachtwoord-voor-tests"

// withAdmin switches the admin interface on, with a cheap hash so the race
// build stays fast.
func withAdmin() option {
	hash, err := bcrypt.GenerateFromPassword([]byte(adminPassword), bcrypt.MinCost)
	if err != nil {
		panic(err)
	}
	return withEnv("ADMIN_PASSWORD_HASH", string(hash))
}

var csrfRe = regexp.MustCompile(`name="csrf" value="([0-9a-f]{64})"`)

type adminClient struct {
	h       *harness
	c       *http.Client
	csrf    string
	lastURL *url.URL
	cookies []*http.Cookie
}

func (h *harness) admin() *adminClient {
	jar, _ := cookiejar.New(nil)
	return &adminClient{h: h, c: &http.Client{Jar: jar, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (a *adminClient) url(path string) string { return "http://" + a.h.app.AdminAddr() + path }

func (a *adminClient) do(req *http.Request) (*http.Response, string) {
	a.h.t.Helper()
	a.lastURL = req.URL
	resp, err := a.c.Do(req)
	if err != nil {
		a.h.t.Fatalf("%s %s: %v", req.Method, req.URL.Path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if m := csrfRe.FindSubmatch(b); m != nil && resp.StatusCode == 200 {
		a.csrf = string(m[1])
	}
	return resp, string(b)
}

func (a *adminClient) get(path string) (*http.Response, string) {
	req, _ := http.NewRequest("GET", a.url(path), nil)
	return a.do(req)
}

// post submits a form with the CSRF token of the last page seen.
func (a *adminClient) post(path string, form url.Values) (*http.Response, string) {
	if form == nil {
		form = url.Values{}
	}
	if form.Get("csrf") == "" {
		form.Set("csrf", a.csrf)
	}
	req, _ := http.NewRequest("POST", a.url(path), strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return a.do(req)
}

func (a *adminClient) login(password string) *http.Response {
	a.get("/login")
	resp, _ := a.post("/login", url.Values{"username": {"admin"}, "password": {password}})
	if resp.StatusCode == http.StatusSeeOther {
		a.get("/")
	}
	return resp
}

func (h *harness) loggedIn() *adminClient {
	h.t.Helper()
	a := h.admin()
	if resp := a.login(adminPassword); resp.StatusCode != http.StatusSeeOther {
		h.t.Fatalf("inloggen: status %d", resp.StatusCode)
	}
	return a
}

func sourceForm(short, target string) url.Values {
	return url.Values{"short_name": {short}, "target": {target}, "mode": {"queue"}, "methods": {"POST", "GET"}, "enabled": {"1"}, "mirror_timeout": {"5"}}
}

func (h *harness) sourceByPrefix(prefix string) *source.Source {
	h.t.Helper()
	for _, s := range h.app.Sources().All() {
		if strings.HasPrefix(s.Name, prefix) {
			return s
		}
	}
	h.t.Fatalf("no source starts with %q", prefix)
	return nil
}

func (h *harness) auditActions() map[string]int {
	h.t.Helper()
	list, err := h.app.Store().ListAudit(context.Background(), 500)
	if err != nil {
		h.t.Fatal(err)
	}
	out := map[string]int{}
	for _, e := range list {
		out[e.Action]++
	}
	return out
}

func TestAdmin18_ListenersAreSeparate(t *testing.T) {
	p := newPortal(t)
	h := start(t, withAdmin())
	h.addSource(source.Input{Name: "shop", Target: p.URL()})
	for _, path := range append([]string{"/login", "/static/app.css", "/favicon.ico", "/sources/1", "/events/1", "/events/webhook/1", "/logout"}, admin.PagePaths[1:]...) {
		if resp, _ := h.send("GET", path, nil, nil); resp.StatusCode != 404 {
			t.Errorf("public listener: GET %s returned %d, expected 404", path, resp.StatusCode)
		}
	}
	if resp, _ := h.send("POST", "/login", nil, []byte("password=x")); resp.StatusCode != 404 {
		t.Errorf("public listener: POST /login returned %d", resp.StatusCode)
	}
	a := h.loggedIn()
	for _, path := range []string{"/health", "/in/shop", "/in/shop/x", "/in/"} {
		if resp, _ := a.get(path); resp.StatusCode != 404 {
			t.Errorf("admin listener: GET %s returned %d, expected 404", path, resp.StatusCode)
		}
		if resp, _ := a.post(path, nil); resp.StatusCode != 404 {
			t.Errorf("admin listener: POST %s returned %d, expected 404", path, resp.StatusCode)
		}
	}
	if p.Count() != 0 || len(h.events("shop")) != 0 {
		t.Error("admin listener treated a request as a webhook")
	}
}

func TestAdmin19_LoginRequiredAndCSRF(t *testing.T) {
	p := newPortal(t)
	h := start(t, withAdmin())
	src := h.addSource(source.Input{Name: "shop", Target: p.URL()})
	ev := h.post("/in/shop", nil, []byte("x"))
	row := h.waitStatus("shop", ev.EventID, store.StatusDelivered)

	pages := append([]string{fmt.Sprintf("/sources/%d", src.ID), fmt.Sprintf("/events/%d", row.ID), fmt.Sprintf("/events/webhook/%d", row.ReceiptID)}, admin.PagePaths...)
	anon := h.admin()
	_, loginPage := anon.get("/login")
	requirePageText(t, loginPage, `rel="icon" href="/favicon.ico"`)
	if resp, icon := anon.get("/favicon.ico"); resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "image/x-icon" || !strings.HasPrefix(icon, "\x00\x00\x01\x00") {
		t.Fatal("login favicon was not served as an ICO image")
	}
	for _, path := range pages {
		resp, _ := anon.get(path)
		if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/login" {
			t.Errorf("before sign-in: GET %s returned %d redirected to %q", path, resp.StatusCode, resp.Header.Get("Location"))
		}
	}
	posts := []string{"/sources", fmt.Sprintf("/sources/%d/delete", src.ID), fmt.Sprintf("/events/%d/replay", row.ID), "/queue/retry", "/logout"}
	for _, path := range posts {
		if resp, _ := anon.post(path, url.Values{"csrf": {"x"}, "confirm": {"1"}}); resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/login" {
			t.Errorf("before sign-in: POST %s returned %d", path, resp.StatusCode)
		}
	}

	a := h.loggedIn()
	for _, path := range pages {
		resp, body := a.get(path)
		if resp.StatusCode != 200 {
			t.Errorf("after sign-in: GET %s returned %d", path, resp.StatusCode)
		}
		for name, want := range map[string]string{
			"Content-Security-Policy": "default-src 'self'; base-uri 'none'; object-src 'none'; frame-ancestors 'none'; form-action 'self'", "X-Frame-Options": "DENY", "X-Content-Type-Options": "nosniff",
			"Referrer-Policy": "no-referrer", "Cache-Control": "no-store",
		} {
			if resp.Header.Get(name) != want {
				t.Errorf("GET %s: header %s = %q", path, name, resp.Header.Get(name))
			}
		}
		if strings.Contains(body, "<script>") || strings.Contains(body, " onclick=") || strings.Contains(body, "style=") {
			t.Errorf("GET %s contains an inline script or style", path)
		}
	}
	for _, path := range posts {
		for _, token := range []string{"fout", strings.Repeat("0", 64)} {
			if resp, _ := a.post(path, url.Values{"csrf": {token}, "confirm": {"1"}}); resp.StatusCode != http.StatusForbidden {
				t.Errorf("invalid CSRF token on %s returned %d, expected 403", path, resp.StatusCode)
			}
		}
	}
	if _, ok := h.app.Sources().ByID(src.ID); !ok || p.Count() != 1 {
		t.Fatal("an action accepted an invalid CSRF token")
	}
	// The session cookie has the required attributes.
	fresh := h.admin()
	fresh.get("/login")
	resp, _ := fresh.post("/login", url.Values{"username": {"admin"}, "password": {adminPassword}})
	cookie := strings.Join(resp.Header.Values("Set-Cookie"), "\n")
	for _, want := range []string{"relay_session=", "HttpOnly", "SameSite=Strict", "Max-Age=28800"} {
		if !strings.Contains(cookie, want) {
			t.Errorf("session cookie is missing %q: %s", want, cookie)
		}
	}
	// Logging out ends the session.
	a.get("/")
	if resp, _ := a.post("/logout", nil); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("sign-out returned %d", resp.StatusCode)
	}
	if resp, _ := a.get("/"); resp.StatusCode != http.StatusSeeOther {
		t.Errorf("session remains valid after sign-out (%d)", resp.StatusCode)
	}
	// A session ends after eight hours.
	b := h.loggedIn()
	h.clock.Advance(8*time.Hour + time.Second)
	if resp, _ := b.get("/"); resp.StatusCode != http.StatusSeeOther {
		t.Errorf("session remains valid after eight hours (%d)", resp.StatusCode)
	}
}

func TestAdmin20_AddSourceWorksImmediately(t *testing.T) {
	p := newPortal(t)
	h := start(t, withAdmin(), withYAML("public_base_url: https://hooks.example.nl"))
	a := h.loggedIn()

	resp, body := a.post("/sources", sourceForm("Niet Geldig", "geen-url"))
	if resp.StatusCode != 422 || !strings.Contains(body, `value="Niet Geldig"`) || !strings.Contains(body, `value="geen-url"`) {
		t.Fatalf("invalid input returned %d and lost the submitted values", resp.StatusCode)
	}
	if len(h.app.Sources().All()) != 0 {
		t.Fatal("invalid source was stored")
	}

	resp, _ = a.post("/sources", sourceForm("winkel", p.URL()+"/hooks"))
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("creating source returned %d", resp.StatusCode)
	}
	src := h.sourceByPrefix("winkel-")
	if !regexp.MustCompile(`^winkel-[0-9a-f]{16}$`).MatchString(src.Name) {
		t.Fatalf("name %q is missing the short name or 16 hex characters", src.Name)
	}
	_, page := a.get(resp.Header.Get("Location"))
	if !strings.Contains(page, `value="https://hooks.example.nl/in/`+src.Name+`"`) || !strings.Contains(page, "data-copy=") {
		t.Fatal("page did not show the full webhook URL and copy button")
	}

	ev := h.post("/in/"+src.Name+"/order", nil, []byte("direct"))
	h.waitStatus(src.Name, ev.EventID, store.StatusDelivered)
	if got := p.Requests()[0]; got.URI != "/hooks/order" || string(got.Body) != "direct" {
		t.Fatalf("delivery through the new source: %s %q", got.URI, got.Body)
	}

	// Changing the target takes effect at once as well.
	other := newPortal(t)
	form := sourceForm("", other.URL())
	form.Del("short_name")
	if resp, _ := a.post(fmt.Sprintf("/sources/%d", src.ID), form); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("updating source returned %d", resp.StatusCode)
	}
	ev = h.post("/in/"+src.Name, nil, []byte("naar het nieuwe doel"))
	h.waitStatus(src.Name, ev.EventID, store.StatusDelivered)
	if other.Count() != 1 || p.Count() != 1 {
		t.Fatalf("after changing destination: %d requests at old target, %d at new", p.Count(), other.Count())
	}
}

func TestAdmin21_DisabledSource(t *testing.T) {
	p := newPortal(t)
	p.SetStatus(503, "")
	h := start(t, withAdmin())
	src := h.addSource(source.Input{Name: "shop", Target: p.URL()})
	a := h.loggedIn()

	first := h.post("/in/shop", nil, []byte("1"))
	second := h.post("/in/shop", nil, []byte("2"))
	h.waitAttempts("shop", first.EventID, 1)

	if resp, _ := a.post(fmt.Sprintf("/sources/%d/toggle", src.ID), nil); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("disable returned %d", resp.StatusCode)
	}
	if resp, _ := h.send("POST", "/in/shop", nil, []byte("3")); resp.StatusCode != 404 {
		t.Fatalf("disabled source returned %d, expected 404", resp.StatusCode)
	}
	p.SetStatus(200, "")
	h.clock.Advance(2 * time.Hour)
	never(t, "delivery from a disabled source", func() bool { return p.Count() > 1 })
	if n := len(h.events("shop")); n != 2 {
		t.Fatalf("retained %d events, expected 2", n)
	}

	if resp, _ := a.post(fmt.Sprintf("/sources/%d/toggle", src.ID), nil); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("enable returned %d", resp.StatusCode)
	}
	h.waitStatus("shop", second.EventID, store.StatusDelivered)
	if got := p.Requests(); len(got) != 3 || string(got[1].Body) != "1" || string(got[2].Body) != "2" {
		t.Fatalf("after enabling: %d requests, expected the two stored events in order", len(got))
	}
	if resp, _ := h.send("POST", "/in/shop", nil, []byte("4")); resp.StatusCode != 200 {
		t.Fatalf("enabled source returned %d", resp.StatusCode)
	}
}

func TestAdmin22_ScriptIsShownAsText(t *testing.T) {
	p := newPortal(t)
	p.SetStatus(500, "<script>alert('antwoord')</script>")
	h := start(t, withAdmin())
	h.addSource(source.Input{Name: "shop", Target: p.URL()})
	ev := h.post("/in/shop/pad?q=<script>alert('query')</script>", http.Header{"X-Evil": {"<script>alert('header')</script>"}},
		[]byte("<script>alert('body')</script><img src=x onerror=alert(1)>"))
	row := h.waitAttempts("shop", ev.EventID, 1)

	a := h.loggedIn()
	for _, path := range []string{fmt.Sprintf("/events/%d", row.ID), "/queue", "/events"} {
		resp, body := a.get(path)
		if resp.StatusCode != 200 {
			t.Fatalf("GET %s returned %d", path, resp.StatusCode)
		}
		if strings.Contains(body, "<script>alert") || strings.Contains(body, "<img src=x") {
			t.Errorf("GET %s rendered the payload as HTML", path)
		}
	}
	_, body := a.get(fmt.Sprintf("/events/%d", row.ID))
	for _, marker := range []string{"alert(&#39;body&#39;)", "alert(&#39;header&#39;)", "alert(&#39;antwoord&#39;)", "&lt;script&gt;", "&lt;img src=x"} {
		if !strings.Contains(body, marker) {
			t.Errorf("event page did not display %q as text", marker)
		}
	}

	// A body that is not valid UTF-8 is shown as a hex preview.
	bin := h.post("/in/shop", nil, []byte{0xff, 0xfe, 0x00, 0x01, '<', 's'})
	_, body = a.get(fmt.Sprintf("/events/%d", h.event("shop", bin.EventID).ID))
	if !strings.Contains(body, "ff fe 00 01 3c 73") || !strings.Contains(body, "hexadecimal") {
		t.Error("binary body was not displayed as hexadecimal")
	}
}

func TestAdmin23_VerifySecretStaysSecret(t *testing.T) {
	const secret = "GEHEIM-9f3a7c-verify-waarde"
	p := newPortal(t)
	h := start(t, withAdmin())
	a := h.loggedIn()

	form := sourceForm("hmac", p.URL())
	form.Set("verify_type", "hmac_sha256")
	form.Set("verify_header", "X-Sig")
	form.Set("verify_encoding", "hex")
	form.Set("verify_secret", secret)
	form.Set("target", "ongeldig") // first a failed save: the secret must not come back in the form
	if resp, body := a.post("/sources", form); resp.StatusCode != 422 || strings.Contains(body, secret) {
		t.Fatalf("form exposed the secret after validation failed (status %d)", resp.StatusCode)
	}
	form.Set("target", p.URL())
	if resp, _ := a.post("/sources", form); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("creating HMAC source returned %d", resp.StatusCode)
	}
	form = sourceForm("token", p.URL())
	form.Set("verify_type", "token")
	form.Set("verify_header", "X-Token")
	form.Set("verify_secret", secret)
	if resp, _ := a.post("/sources", form); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("creating token source returned %d", resp.StatusCode)
	}
	tok := h.sourceByPrefix("token-")
	hm := h.sourceByPrefix("hmac-")

	// The secret really works, and an edit with an empty field keeps it.
	ev := h.post("/in/"+tok.Name, http.Header{"X-Token": {secret}}, []byte("x"))
	row := h.waitStatus(tok.Name, ev.EventID, store.StatusDelivered)
	edit := sourceForm("", p.URL()+"/nieuw")
	edit.Del("short_name")
	edit.Set("verify_type", "token")
	edit.Set("verify_header", "X-Token")
	if resp, _ := a.post(fmt.Sprintf("/sources/%d", tok.ID), edit); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("updating with an empty secret returned %d", resp.StatusCode)
	}
	if resp, _ := h.send("POST", "/in/"+tok.Name, http.Header{"X-Token": {secret}}, []byte("y")); resp.StatusCode != 200 {
		t.Fatalf("stored secret no longer works after an empty update (%d)", resp.StatusCode)
	}
	if resp, _ := h.send("POST", "/in/"+tok.Name, http.Header{"X-Token": {"fout"}}, []byte("z")); resp.StatusCode != 401 {
		t.Fatalf("incorrect token returned %d", resp.StatusCode)
	}

	pages := append([]string{fmt.Sprintf("/sources/%d", tok.ID), fmt.Sprintf("/sources/%d", hm.ID), fmt.Sprintf("/events/%d", row.ID), fmt.Sprintf("/events/webhook/%d", row.ReceiptID)}, admin.PagePaths...)
	for _, path := range pages {
		if _, body := a.get(path); strings.Contains(body, secret) {
			t.Errorf("secret appeared on page %s", path)
		}
	}
	for _, args := range [][]string{{"sources"}, {"status"}, {"pending"}, {"check-config"}} {
		if out, errOut, _ := h.cli(args...); strings.Contains(out+errOut, secret) {
			t.Errorf("secret appeared in relay %s output", args[0])
		}
	}
	if strings.Contains(h.logs.String(), secret) {
		t.Error("secret appeared in the log")
	}
	for _, r := range p.Requests() {
		if r.Header.Get("X-Token") != "" {
			t.Error("token header reached the destination")
		}
	}

	// Raw database: read only after the relay has stopped.
	dbPath := strings.TrimSuffix(h.cfgPath, "config.yaml") + "relay.sqlite"
	h.stop()
	for _, f := range []string{dbPath, dbPath + "-wal"} {
		if b, err := os.ReadFile(f); err == nil && bytes.Contains(b, []byte(secret)) {
			t.Errorf("secret appears in plaintext in %s", f)
		}
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT name, verify_secret FROM sources`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var name, enc string
		rows.Scan(&name, &enc)
		n++
		if !strings.HasPrefix(enc, "v1:") || len(enc) < 40 {
			t.Errorf("source %s: verify_secret is not encrypted (%q)", name, enc)
		}
	}
	if n != 2 {
		t.Fatalf("database contains %d sources", n)
	}
}

func TestAdmin24_LoginLimit(t *testing.T) {
	h := start(t, withAdmin())
	a := h.admin()
	for i := 1; i <= 5; i++ {
		if resp := a.login("fout-wachtwoord"); resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("incorrect attempt %d returned %d, expected 401", i, resp.StatusCode)
		}
		h.clock.Advance(time.Minute)
	}
	if resp := a.login("fout-wachtwoord"); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("sixth incorrect attempt returned %d, expected 429", resp.StatusCode)
	}
	if resp := a.login(adminPassword); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("correct password during lockout returned %d, expected 429", resp.StatusCode)
	}
	h.clock.Advance(15 * time.Minute)
	if resp := a.login(adminPassword); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("correct password after fifteen minutes returned %d", resp.StatusCode)
	}
	got := h.auditActions()
	if got["sign-in failed"] != 5 || got["sign-in blocked"] != 1 || got["sign-in successful"] != 1 {
		t.Fatalf("sign-in audit entries: %v", got)
	}
}

func TestAdmin25_ConfigSourcesAreImportedOnce(t *testing.T) {
	p := newPortal(t)
	h := start(t, withEnv("WOO_SECRET", "woo-geheim"), withYAML(`sources:
  - name: woocommerce-nl
    target: `+p.URL()+`/woo
    id_header: X-WC-Webhook-Delivery-ID
    verify_type: hmac_sha256
    verify_header: X-WC-Webhook-Signature
    verify_encoding: base64
    verify_secret: ${WOO_SECRET}
  - name: vast
    target: `+p.URL()+`/vast
    response_body: "TRUE"`))
	if n := len(h.app.Sources().All()); n != 2 {
		t.Fatalf("%d sources after first start, expected 2", n)
	}
	if !strings.Contains(h.logs.String(), "sources imported from config.yaml") {
		t.Error("import was not logged")
	}
	if resp, body := h.send("POST", "/in/vast", nil, []byte("x")); resp.StatusCode != 200 || string(body) != "TRUE" {
		t.Fatalf("imported source: %d %q", resp.StatusCode, body)
	}
	if resp, _ := h.send("POST", "/in/woocommerce-nl", nil, []byte("x")); resp.StatusCode != 401 {
		t.Fatalf("imported verified source without a signature returned %d", resp.StatusCode)
	}

	woo, _ := h.app.Sources().ByName("woocommerce-nl")
	if err := h.app.Sources().SetEnabled(context.Background(), woo.ID, false, source.Actor{IP: "test"}); err != nil {
		t.Fatal(err)
	}
	h.restart()
	woo, ok := h.app.Sources().ByName("woocommerce-nl")
	if !ok || woo.Enabled || len(h.app.Sources().All()) != 2 {
		t.Fatal("restart imported the config again and overwrote the database")
	}

	// Wait for durable delivery before deleting the source, including after a restart.
	h.waitStatus("vast", h.events("vast")[0].EventID, store.StatusDelivered)

	// Even with an empty table the import does not happen a second time.
	for _, s := range h.app.Sources().All() {
		if err := h.app.Sources().Delete(context.Background(), s.ID, source.Actor{IP: "test"}); err != nil {
			t.Fatal(err)
		}
	}
	h.restart()
	if n := len(h.app.Sources().All()); n != 0 {
		t.Fatalf("deleted sources returned after restart (%d)", n)
	}
	if got := h.auditActions()["sources imported"]; got != 1 {
		t.Fatalf("%d import audit entries, expected 1", got)
	}
}

func TestAdmin26_NewURL(t *testing.T) {
	p := newPortal(t)
	p.SetStatus(503, "")
	h := start(t, withAdmin())
	src := h.addSource(source.Input{Name: "shop", Target: p.URL()})
	delivered := h.post("/in/shop", nil, []byte("oud"))
	h.waitAttempts("shop", delivered.EventID, 1)
	a := h.loggedIn()

	// Without JavaScript the first POST asks for confirmation.
	resp, body := a.post(fmt.Sprintf("/sources/%d/rename", src.ID), nil)
	if resp.StatusCode != 200 || !strings.Contains(body, `name="confirm" value="1"`) {
		t.Fatalf("without confirmation: status %d", resp.StatusCode)
	}
	if _, ok := h.app.Sources().ByName("shop"); !ok {
		t.Fatal("name changed without confirmation")
	}
	if resp, _ := a.post(fmt.Sprintf("/sources/%d/rename", src.ID), url.Values{"confirm": {"1"}}); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("regenerating URL returned %d", resp.StatusCode)
	}
	renamed, _ := h.app.Sources().ByID(src.ID)
	if !regexp.MustCompile(`^shop-[0-9a-f]{16}$`).MatchString(renamed.Name) {
		t.Fatalf("new name %q", renamed.Name)
	}
	if resp, _ := h.send("POST", "/in/shop", nil, []byte("x")); resp.StatusCode != 404 {
		t.Fatalf("old URL returned %d, expected 404", resp.StatusCode)
	}
	if len(h.events("shop")) != 0 || len(h.events(renamed.Name)) != 1 {
		t.Fatal("existing event did not move with its source")
	}

	p.SetStatus(200, "")
	h.clock.Advance(time.Minute)
	fresh := h.post("/in/"+renamed.Name, nil, []byte("nieuw"))
	h.waitStatus(renamed.Name, fresh.EventID, store.StatusDelivered)
	reqs := p.Requests()
	last := reqs[len(reqs)-2:]
	if string(last[0].Body) != "oud" || string(last[1].Body) != "nieuw" || last[0].Header.Get("X-Relay-Source") != renamed.Name {
		t.Fatalf("after rename: %q then %q, source %q", last[0].Body, last[1].Body, last[0].Header.Get("X-Relay-Source"))
	}
}

func TestAdmin27_AuditLog(t *testing.T) {
	const secret = "AUDIT-geheim-4be1"
	p := newPortal(t)
	h := start(t, withAdmin())
	a := h.loggedIn()

	form := sourceForm("audit", p.URL())
	form.Set("verify_type", "token")
	form.Set("verify_header", "X-Token")
	form.Set("verify_secret", secret)
	a.post("/sources", form)
	src := h.sourceByPrefix("audit-")
	id := src.ID

	ev := h.post("/in/"+src.Name, http.Header{"X-Token": {secret}}, []byte("x"))
	row := h.waitStatus(src.Name, ev.EventID, store.StatusDelivered)

	form.Del("short_name")
	form.Set("verify_secret", secret+"-nieuw")
	form.Set("target", p.URL()+"/v2")
	steps := []struct {
		path string
		form url.Values
	}{
		{fmt.Sprintf("/sources/%d", id), form},
		{fmt.Sprintf("/sources/%d/toggle", id), nil},
		{fmt.Sprintf("/sources/%d/toggle", id), nil},
		{fmt.Sprintf("/events/%d/replay", row.ID), url.Values{"confirm": {"1"}}},
		{"/queue/retry", nil},
		{fmt.Sprintf("/test/%d", id), nil},
		{fmt.Sprintf("/sources/%d/rename", id), url.Values{"confirm": {"1"}}},
	}
	for _, st := range steps {
		if resp, _ := a.post(st.path, st.form); resp.StatusCode >= 400 {
			t.Fatalf("POST %s returned %d", st.path, resp.StatusCode)
		}
		a.get("/")
	}
	src, _ = h.app.Sources().ByID(id)
	p.SetStatus(500, "")
	stuck := h.post("/in/"+src.Name, http.Header{"X-Token": {secret + "-nieuw"}}, []byte("blijft hangen"))
	stuckRow := h.waitAttempts(src.Name, stuck.EventID, 1)
	if resp, _ := a.post(fmt.Sprintf("/sources/%d/delete", id), url.Values{"confirm": {"1"}}); resp.Header.Get("Location") != "/sources?err=pending" {
		t.Fatalf("deleting a source with a pending event was allowed (%d %s)", resp.StatusCode, resp.Header.Get("Location"))
	}
	if resp, _ := a.post(fmt.Sprintf("/events/%d/reject", stuckRow.ID), nil); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("reject returned %d", resp.StatusCode)
	}
	if got := h.event(src.Name, stuck.EventID); got.Status != store.StatusRejected {
		t.Fatalf("rejected event has status %q", got.Status)
	}
	if resp, _ := a.post(fmt.Sprintf("/sources/%d/delete", id), url.Values{"confirm": {"1"}}); resp.Header.Get("Location") != "/sources?ok=deleted" {
		t.Fatalf("delete returned %d %s", resp.StatusCode, resp.Header.Get("Location"))
	}
	a.get("/")
	a.post("/logout", nil)

	got := h.auditActions()
	for action, want := range map[string]int{
		"sign-in successful": 1, "source added": 1, "source updated": 1, "source disabled": 1, "source enabled": 1,
		"replay": 1, "retry now": 1, "test-event": 1, "new URL generated": 1,
		"event rejected": 1, "source deleted": 1, "sign out": 1,
	} {
		if got[action] != want {
			t.Errorf("audit log: %d entries %q, expected %d (all: %v)", got[action], action, want, got)
		}
	}
	list, _ := h.app.Store().ListAudit(context.Background(), 500)
	for _, e := range list {
		if strings.Contains(e.Details+e.Action+e.Source, secret) {
			t.Errorf("audit entry contains secret: %+v", e)
		}
		if e.IP != "127.0.0.1" {
			t.Errorf("audit entry is missing its IP address: %+v", e)
		}
	}
	b := h.loggedIn()
	if _, body := b.get("/audit"); strings.Contains(body, secret) || !strings.Contains(body, "verify_secret changed") {
		t.Error("audit log exposed the secret or omitted its rotation")
	}
}

// Parallel wrong passwords must not get more than five real attempts.
func TestAdminLoginLimitHoldsUnderConcurrency(t *testing.T) {
	h := start(t, withAdmin())
	results := make(chan int, 30)
	for i := 0; i < 30; i++ {
		go func() {
			a := h.admin()
			results <- a.login("fout-wachtwoord").StatusCode
		}()
	}
	counts := map[int]int{}
	for i := 0; i < 30; i++ {
		counts[<-results]++
	}
	if counts[http.StatusUnauthorized] != 5 || counts[http.StatusTooManyRequests] != 25 {
		t.Fatalf("30 concurrent failed attempts: %v, expected five 401 and twenty-five 429 responses", counts)
	}
}

// A change whose request is aborted must still reach the register.
func TestAdminAbortedRequestKeepsRegisterInSync(t *testing.T) {
	p := newPortal(t)
	h := start(t)
	src := h.addSource(source.Input{Name: "shop", Target: p.URL()})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	renamed, err := h.app.Sources().Rename(ctx, src.ID, source.Actor{IP: "test"})
	if err != nil {
		t.Fatalf("rename during canceled request: %v", err)
	}
	if got, ok := h.app.Sources().ByName(renamed.Name); !ok || got.ID != src.ID {
		t.Fatal("new source name is missing from the registry")
	}
	if resp, _ := h.send("POST", "/in/"+renamed.Name, nil, []byte("x")); resp.StatusCode != 200 {
		t.Fatalf("new URL returned %d", resp.StatusCode)
	}
	if err := h.app.Sources().SetEnabled(ctx, src.ID, false, source.Actor{IP: "test"}); err != nil {
		t.Fatal(err)
	}
	if resp, _ := h.send("POST", "/in/"+renamed.Name, nil, []byte("x")); resp.StatusCode != 404 {
		t.Fatalf("source disabled during canceled request returned %d, expected 404", resp.StatusCode)
	}
}

// A paused source keeps accepting and storing, but delivers nothing until resumed.
func TestAdminPauseSource(t *testing.T) {
	p := newPortal(t)
	h := start(t, withAdmin())
	src := h.addSource(source.Input{Name: "shop", Target: p.URL()})
	a := h.loggedIn()

	if resp, _ := a.post(fmt.Sprintf("/sources/%d/pause", src.ID), nil); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("pause returned %d", resp.StatusCode)
	}
	first := h.post("/in/shop", nil, []byte("1"))
	second := h.post("/in/shop", nil, []byte("2"))
	h.clock.Advance(2 * time.Hour)
	never(t, "delivery while paused", func() bool { return p.Count() > 0 })
	if ev := h.event("shop", first.EventID); ev.Status != store.StatusPending || ev.Attempts != 0 {
		t.Fatalf("event while paused: %q, %d attempts", ev.Status, ev.Attempts)
	}
	// Waiting on purpose is not an alarm.
	resp, body := h.send("GET", "/health", nil, nil)
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"pending":0`) {
		t.Fatalf("/health while paused: %d %s", resp.StatusCode, body)
	}
	if _, page := a.get("/"); !strings.Contains(page, "paused") || strings.Contains(page, "Delivery delayed for") {
		t.Error("overview omitted the pause or reported the paused source as stalled")
	}

	h.restart() // the pause survives a restart
	a = h.loggedIn()
	never(t, "delivery after restarting a paused source", func() bool { return p.Count() > 0 })
	if resp, _ := a.post(fmt.Sprintf("/sources/%d/pause", src.ID), nil); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("resume returned %d", resp.StatusCode)
	}
	h.waitStatus("shop", second.EventID, store.StatusDelivered)
	if got := p.Requests(); len(got) != 2 || string(got[0].Body) != "1" || string(got[1].Body) != "2" {
		t.Fatalf("after resume: %d requests, expected both events in order", len(got))
	}
	acts := h.auditActions()
	if acts["delivery paused"] != 1 || acts["delivery resumed"] != 1 {
		t.Errorf("audit_log: %v", acts)
	}
}

// A login survives a restart; logging out really ends it, also after a restart.
func TestAdminSessionSurvivesRestart(t *testing.T) {
	p := newPortal(t)
	h := start(t, withAdmin())
	src := h.addSource(source.Input{Name: "shop", Target: p.URL(), IDHeader: "X-Id", VerifyType: "hmac_sha256", VerifyHeader: "X-Sig", VerifyEncoding: "hex", VerifySecret: "geheim-voor-curl"})
	a := h.loggedIn()
	token := a.csrf
	h.restart()
	a.c.Jar = rebase(t, a, h)
	resp, page := a.get(fmt.Sprintf("/sources/%d", src.ID))
	if resp.StatusCode != 200 {
		t.Fatalf("session lost on restart (status %d)", resp.StatusCode)
	}
	if a.csrf != token {
		t.Error("CSRF token changed after restart")
	}
	for _, want := range []string{"cURL example", "curl -i -X POST", "X-Id: example-001", "X-Sig:", "$SIG", "openssl dgst -sha256 -hmac"} {
		if !strings.Contains(page, want) {
			t.Errorf("cURL example is missing %q", want)
		}
	}
	if strings.Contains(page, "geheim-voor-curl") {
		t.Error("cURL example contains the verification secret")
	}
	if resp, _ := a.post("/logout", nil); resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("sign-out returned %d", resp.StatusCode)
	}
	h.restart()
	a.c.Jar = rebase(t, a, h)
	if resp, _ := a.get("/"); resp.StatusCode != http.StatusSeeOther {
		t.Errorf("session remained valid after sign-out and restart (%d)", resp.StatusCode)
	}
	h.stop()
	raw, _ := os.ReadFile(strings.TrimSuffix(h.cfgPath, "config.yaml") + "relay.sqlite")
	for _, c := range a.cookies {
		if c.Name == "relay_session" && bytes.Contains(raw, []byte(c.Value)) {
			t.Error("session cookie stored in plaintext")
		}
	}
}

// rebase carries the cookies over to the new port the admin listener got
// after a restart (cookies are tied to host and port in the test client).
func rebase(t *testing.T, a *adminClient, h *harness) http.CookieJar {
	t.Helper()
	if a.cookies == nil {
		old := a.lastURL
		a.cookies = a.c.Jar.Cookies(old)
	}
	jar, _ := cookiejar.New(nil)
	u, _ := url.Parse(a.url("/"))
	jar.SetCookies(u, a.cookies)
	return jar
}
