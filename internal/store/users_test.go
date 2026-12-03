package store

import (
	"context"
	"errors"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestAccountLifecycle(t *testing.T) {
	ctx := context.Background()
	st := openTemp(t)
	hash, _ := bcrypt.GenerateFromPassword([]byte("fixture password"), bcrypt.MinCost)
	other, _ := bcrypt.GenerateFromPassword([]byte("second password"), bcrypt.MinCost)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(st.BootstrapAdmin(ctx, string(hash)))
	must(st.BootstrapAdmin(ctx, string(other)))
	admin, stored, err := st.LoginUser(ctx, "ADMIN")
	must(err)
	if stored != string(hash) {
		t.Fatal("bootstrap overwrote existing password")
	}
	must(st.CreateUser(ctx, "Reader", string(hash), RoleViewer))
	if err := st.CreateUser(ctx, "reader", string(hash), RoleViewer); !errors.Is(err, ErrUserTaken) {
		t.Fatalf("duplicate login: %v", err)
	}
	for _, err := range []error{st.SetUserRole(ctx, admin.ID, RoleViewer), st.SetUserEnabled(ctx, admin.ID, false)} {
		if !errors.Is(err, ErrLastAdmin) {
			t.Fatal(err)
		}
	}
	u, _, err := st.LoginUser(ctx, "reader")
	must(err)
	must(st.SaveSession(ctx, "token", "csrf", 100, 1, u))
	must(st.SetUserRole(ctx, u.ID, RoleViewer))
	bound, csrf, err := st.Session(ctx, "token", 90)
	must(err)
	if bound.ID != u.ID || csrf != "csrf" {
		t.Fatal("incorrect session binding")
	}
	if _, _, err := st.Session(ctx, "token", 100); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired session: %v", err)
	}
	must(st.ResetUserPassword(ctx, u.ID, string(other)))
	if _, _, err := st.Session(ctx, "token", 90); !errors.Is(err, ErrNotFound) {
		t.Fatalf("revoked session: %v", err)
	}
	if err := st.SaveSession(ctx, "stale", "csrf", 100, 1, u); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale login: %v", err)
	}
	must(st.SetUserEnabled(ctx, u.ID, false))
	if _, _, err := st.LoginUser(ctx, "reader"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	_, err = st.w.ExecContext(ctx, "INSERT INTO sessions(token_hash,csrf,expires_at) VALUES('legacy','legacy',100)")
	must(err)
	if _, _, err := st.Session(ctx, "legacy", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("legacy anonymous session: %v", err)
	}
}
