package admin

import (
	"fmt"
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
	"relay/internal/store"
)

func TestManageAccountsThroughAdminRoutes(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "relay.sqlite"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	bootstrap, err := bcrypt.GenerateFromPassword([]byte("initial-password"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.BootstrapAdmin(ctx, string(bootstrap)); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Store: st, Cfg: &config.Config{AdminPasswordHash: string(bootstrap)}, Now: time.Now, Log: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	sessionFor := func(name string) (store.User, string) {
		t.Helper()
		u, _, err := st.LoginUser(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		token := randomToken()
		if err := st.SaveSession(ctx, hashToken(token), "test-csrf", time.Now().Add(sessionTTL).Unix(), time.Now().Unix(), u); err != nil {
			t.Fatal(err)
		}
		return u, token
	}
	request := func(token, method, path string, form url.Values, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.AddCookie(&http.Cookie{Name: sessionCookie, Value: token})
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: got %d, want %d", method, path, w.Code, want)
		}
		return w.Body.String()
	}
	admin, adminToken := sessionFor("admin")
	newUser := url.Values{"username": {"reader"}, "role": {"viewer"}, "password": {"twelve-or-more-bytes"}}
	request(adminToken, "POST", "/users", newUser, 403)
	newUser.Set("csrf", "test-csrf")
	request(adminToken, "POST", "/users", newUser, 303)
	body := request(adminToken, "GET", "/users", nil, 200)
	if !strings.Contains(body, "reader") || strings.Contains(body, newUser.Get("password")) || strings.Contains(body, string(bootstrap)) {
		t.Fatal("unsafe or incomplete account list")
	}
	reader, readerToken := sessionFor("reader")
	request(readerToken, "GET", "/users", nil, 403)
	request(readerToken, "POST", "/users", newUser, 403)
	target := fmt.Sprintf("/users/%d", reader.ID)
	form := url.Values{"csrf": {"test-csrf"}, "password": {"too-short"}}
	request(adminToken, "POST", target+"/password", form, 422)
	form.Set("password", "new-reader-password")
	request(adminToken, "POST", target+"/password", form, 303)
	request(readerToken, "GET", "/users", nil, 303)
	_, stored, err := st.LoginUser(ctx, "reader")
	if err != nil || bcrypt.CompareHashAndPassword([]byte(stored), []byte(form.Get("password"))) != nil {
		t.Fatal("reset did not update stored credentials")
	}
	last := fmt.Sprintf("/users/%d", admin.ID)
	request(adminToken, "POST", last+"/role", url.Values{"role": {"viewer"}, "csrf": {"test-csrf"}}, 422)
	request(adminToken, "POST", last+"/status", url.Values{"enabled": {"false"}, "csrf": {"test-csrf"}}, 422)
	form = url.Values{"csrf": {"test-csrf"}, "enabled": {"false"}}
	request(adminToken, "POST", target+"/status", form, 303)
	if _, _, err := st.LoginUser(ctx, "reader"); err == nil {
		t.Fatal("disabled user can sign in")
	}
	form.Set("enabled", "true")
	request(adminToken, "POST", target+"/status", form, 303)
	request(adminToken, "POST", target+"/role", url.Values{"role": {"admin"}, "csrf": {"test-csrf"}}, 303)
	_, promoted := sessionFor("reader")
	request(promoted, "GET", "/users", nil, 200)
}
