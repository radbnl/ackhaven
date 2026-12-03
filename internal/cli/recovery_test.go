package cli

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/crypto/bcrypt"
	"relay/internal/store"
	"strings"
	"testing"
)

func TestResetAdminRequiresInteractiveInput(t *testing.T) {
	tests := []struct {
		name string
		args []string
		code int
		want string
	}{
		{"missing username", []string{"reset-admin"}, 2, "--username"},
		{"password flag refused", []string{"reset-admin", "--username=owner", "--password=secret-example"}, 2, "flag provided but not defined"},
		{"piped password refused", []string{"reset-admin", "--username=owner"}, 1, "interactive terminal"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			env := Env{Args: tc.args, Stdin: strings.NewReader("secret-example\n"), Stdout: &out, Stderr: &errOut}
			if code := Run(env); code != tc.code || !strings.Contains(errOut.String(), tc.want) {
				t.Fatalf("exit %d, stderr %q", code, errOut.String())
			}
			if strings.Contains(out.String()+errOut.String(), "secret-example") {
				t.Fatal("password was printed")
			}
		})
	}
}

func TestRecoverAdminInvalidatesOnlyTheirSessions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "events.sqlite")
	file := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(file, []byte("relay_secret: only-for-this-offline-command-test\ndb_path: "+path+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(t.Context(), path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	old, err := bcrypt.GenerateFromPassword([]byte("previous-private-password"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"owner", "colleague"} {
		if err := st.CreateUser(t.Context(), name, string(old), store.RoleAdmin); err != nil {
			t.Fatal(err)
		}
		u, _, err := st.LoginUser(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.SaveSession(t.Context(), name+"-hash", "csrf", 500, 100, u); err != nil {
			t.Fatal(err)
		}
	}
	c := command{configPath: file, env: Env{Now: func() time.Time { return time.Unix(100, 0) }, Getenv: func(string) string { return "" }, Stdout: io.Discard, Stderr: io.Discard}}
	pw := []byte("recovered-secret-passphrase")
	if err := c.recoverAdmin("owner", pw); err != nil {
		t.Fatal(err)
	}
	_, hash, err := st.LoginUser(t.Context(), "owner")
	if err != nil || bcrypt.CompareHashAndPassword([]byte(hash), pw) != nil {
		t.Fatalf("new credentials unavailable: %v", err)
	}
	if _, _, err := st.Session(t.Context(), "owner-hash", 101); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("recovered session still active: %v", err)
	}
	if _, _, err := st.Session(t.Context(), "colleague-hash", 101); err != nil {
		t.Fatalf("colleague lost their session: %v", err)
	}
	a, err := st.ListAudit(t.Context(), 5)
	if err != nil || len(a) != 1 || a[0].Details != "owner" || a[0].IP != "cli" {
		t.Fatalf("expected one local recovery audit entry: %v %+v", err, a)
	}
}
