package admin

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
	"relay/internal/config"
	"relay/internal/source"
	"relay/internal/store"
)

func TestViewerLoginPermissionsAndRevocation(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "data.sqlite"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	hash, _ := bcrypt.GenerateFromPassword([]byte("test-fixture"), bcrypt.MinCost)
	registry := source.NewRegistry(st, nil, time.Now, slog.Default())
	// The source slug doubles as a webhook credential. Aggregate screens must not disclose it.
	const secretSlug = "private-source-0123456789abcdef"
	if _, err := registry.Import(ctx, []config.SourceSeed{{Name: secretSlug, Target: "https://example.invalid/hooks"}}); err != nil {
		t.Fatal(err)
	}
	if err := registry.Reload(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Cfg: &config.Config{AdminPasswordHash: string(hash)}, Store: st, Sources: registry, Now: time.Now, Log: slog.Default()})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateUser(ctx, "reader", string(hash), store.RoleViewer); err != nil {
		t.Fatal(err)
	}
	login := func(name, password string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "/login", nil)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		token := w.Result().Cookies()[0]
		form := url.Values{"username": {name}, "password": {password}, "csrf": {token.Value}}
		r = httptest.NewRequest("POST", "/login", strings.NewReader(form.Encode()))
		r.AddCookie(token)
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w = httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	for _, name := range []string{"", "missing"} {
		if w := login(name, "test-fixture"); w.Code != 401 {
			t.Fatalf("unexpected login status %d", w.Code)
		}
	}
	w := login("reader", "test-fixture")
	if w.Code != 303 {
		t.Fatalf("login: %d", w.Code)
	}
	cookie := w.Result().Cookies()[0]
	request := func(method, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		r.AddCookie(cookie)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	for _, path := range []string{"/", "/stats", "/?live=capacity"} {
		if w := request("GET", path); w.Code != 200 || strings.Contains(w.Body.String(), secretSlug) {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
	}
	for _, x := range []struct{ path, method string }{{"/users", "GET"}, {"/sources", "GET"}, {"/events", "GET"}, {"/queue?live=queue", "GET"}, {"/events/1/acknowledge", "POST"}, {"/queue/remove", "POST"}, {"/queue/retry", "POST"}, {"/users", "POST"}} {
		if w := request(x.method, x.path); w.Code != http.StatusForbidden {
			t.Errorf("%s %s: %d", x.method, x.path, w.Code)
		}
	}
	u, _, err := st.LoginUser(ctx, "reader")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetUserEnabled(ctx, u.ID, false); err != nil {
		t.Fatal(err)
	}
	if w := request("GET", "/"); w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/login" {
		t.Fatal("disabled user retained access")
	}
}
