package config

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const secret = "0123456789abcdef0123456789abcdef"

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestDefaults(t *testing.T) {
	c, err := Parse(nil, env(map[string]string{"RELAY_SECRET": secret}))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":8080" || c.AdminListen != "127.0.0.1:8081" || c.DBPath != "/data/relay.sqlite" || c.RelaySecret != secret {
		t.Errorf("standaardwaarden: %+v", c)
	}
	if c.AlertAfterSeconds != 900 || c.KeepDays != 30 || c.DeliverTimeout != 15*time.Second || c.PassthroughTimeout != 30*time.Second || c.MaxBodyBytes != 20971520 {
		t.Errorf("standaardwaarden: %+v", c)
	}
	if got := c.Backoff; len(got) != 4 || got[0] != time.Minute || got[3] != time.Hour {
		t.Errorf("backoff: %v", got)
	}
	if got := c.RejectStatuses; len(got) != 5 || got[0] != 400 || got[4] != 422 {
		t.Errorf("reject_statuses: %v", got)
	}
	if c.MirrorSecret != "" || c.AdminPasswordHash != "" || c.AlertURL != "" || len(c.DebugAllowedHosts) != 0 || len(c.Sources) != 0 {
		t.Errorf("optional values should be empty: %+v", c)
	}
}

func TestEnvExpansion(t *testing.T) {
	const hash = "$2a$12$abcdefghijklmnopqrstuuJ8Vn8d8fZ1o1bZ3F0fQ5vQ2y1pXyWzK" // contains $ but no ${...}
	yaml := `
relay_secret: ${RELAY_SECRET}
admin_password_hash: ${ADMIN_PASSWORD_HASH}
alert_url: "https://hooks.example.nl/alert?token=${ALERT_TOKEN}"
public_base_url: https://hooks.example.nl/
debug_allowed_hosts: [Dev.Example.NL, "localhost:8000"]
backoff: [5s, 1m]
sources:
  - name: woo
    target: https://app.example.nl/webhooks/woo
    verify_type: hmac_sha256
    verify_header: X-WC-Webhook-Signature
    verify_encoding: base64
    verify_secret: ${WOO_SECRET}
`
	c, err := Parse([]byte(yaml), env(map[string]string{
		"RELAY_SECRET":        "'" + secret + "'", // quotes passed on literally by `docker run --env-file`
		"ADMIN_PASSWORD_HASH": hash,
		"ALERT_TOKEN":         "t0k#n: \"x\"",
		"WOO_SECRET":          "a${RELAY_SECRET}b", // must not be expanded a second time
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.RelaySecret != secret {
		t.Errorf("relay_secret %q", c.RelaySecret)
	}
	if c.AdminPasswordHash != hash {
		t.Errorf("bcrypt hash changed: %q", c.AdminPasswordHash)
	}
	if c.AlertURL != `https://hooks.example.nl/alert?token=t0k#n: "x"` {
		t.Errorf("alert_url %q", c.AlertURL)
	}
	if c.PublicBaseURL != "https://hooks.example.nl" {
		t.Errorf("public_base_url %q", c.PublicBaseURL)
	}
	if len(c.DebugAllowedHosts) != 2 || c.DebugAllowedHosts[0] != "dev.example.nl" {
		t.Errorf("debug_allowed_hosts %v", c.DebugAllowedHosts)
	}
	if len(c.Sources) != 1 || c.Sources[0].VerifySecret != "a${RELAY_SECRET}b" {
		t.Errorf("sources %+v", c.Sources)
	}
	if len(c.Backoff) != 2 || c.Backoff[1] != time.Minute {
		t.Errorf("backoff %v", c.Backoff)
	}
}

func TestInvalidConfigIsRefused(t *testing.T) {
	ok := map[string]string{"RELAY_SECRET": secret}
	cases := []struct {
		name, yaml string
		env        map[string]string
		want       string
	}{
		{"geheim ontbreekt", "", map[string]string{}, "RELAY_SECRET"},
		{"geheim te kort", "", map[string]string{"RELAY_SECRET": "kort"}, "RELAY_SECRET"},
		{"onbekende sleutel", "listn: ':1'", ok, "listn"},
		{"duur zonder eenheid", "deliver_timeout: 15", ok, "deliver_timeout"},
		{"backoff leeg", "backoff: []", ok, "backoff"},
		{"backoff te klein", "backoff: [500ms]", ok, "backoff"},
		{"geen yaml", "listen: [", ok, "YAML"},
		{"verminkte hash", "", map[string]string{"RELAY_SECRET": secret, "ADMIN_PASSWORD_HASH": "a2"}, "bcrypt"},
		{"listen", "listen: 8080", ok, "listen"},
		{"status", "reject_statuses: [99]", ok, "reject_statuses"},
		{"debughost met schema", "debug_allowed_hosts: ['https://dev.example.nl']", ok, "debug_allowed_hosts"},
		{"debughost met pad", "debug_allowed_hosts: ['dev.example.nl/x']", ok, "debug_allowed_hosts"},
		{"basis-url met query", "public_base_url: 'https://h.example.nl/?a=1'", ok, "public_base_url"},
		{"keep_days", "keep_days: 0", ok, "keep_days"},
	}
	for _, c := range cases {
		cfg, err := Parse([]byte(c.yaml), env(c.env))
		if err == nil {
			err = cfg.Validate()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, expected a message containing %q", c.name, err, c.want)
		}
	}
}

func TestDatabaseEncryptionKey(t *testing.T) {
	const raw = "5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e"
	file := filepath.Join(t.TempDir(), "database.key")
	if err := os.WriteFile(file, []byte(raw+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		raw, path string
		valid     bool
	}{
		{raw, "", true}, {"", file, true}, {raw, file, false}, {"", "", false}, {"short-invalid-key", "", false}, {"", file + ".missing", false},
	} {
		get := env(map[string]string{"RELAY_SECRET": secret, "DATABASE_ENCRYPTION_KEY": tc.raw, "DATABASE_ENCRYPTION_KEY_FILE": tc.path})
		cfg, err := Parse([]byte("require_database_encryption: true"), get)
		if err == nil {
			err = cfg.Validate()
		}
		if (err == nil) != tc.valid {
			t.Fatalf("file=%t valid=%t: %v", tc.path != "", tc.valid, err)
		}
		if err == nil && hex.EncodeToString(cfg.DatabaseKey) != raw {
			t.Fatal("key changed")
		}
		if err != nil && tc.raw != "" && strings.Contains(err.Error(), tc.raw) {
			t.Fatal("key material in configuration error")
		}
	}
	for _, signingKey := range []string{"RELAY_SECRET", "MIRROR_SECRET"} {
		values := map[string]string{"RELAY_SECRET": secret, "DATABASE_ENCRYPTION_KEY": raw}
		values[signingKey] = raw
		cfg, err := Parse(nil, env(values))
		if err != nil {
			t.Fatal(err)
		}
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "dedicated database key") || strings.Contains(err.Error(), raw) {
			t.Fatalf("reused %s must be refused without exposing its value", signingKey)
		}
	}
}
