package source

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"relay/internal/config"
	"relay/internal/store"
)

const relaySecret = "0123456789abcdef0123456789abcdef"

func TestBoxRoundTrip(t *testing.T) {
	box, err := NewBox(relaySecret)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := box.Seal("geheim-van-de-afzender")
	b, _ := box.Seal("geheim-van-de-afzender")
	if a == b {
		t.Fatal("repeated encryption produced the same ciphertext")
	}
	if !strings.HasPrefix(a, "v1:") || strings.Contains(a, "geheim") {
		t.Fatalf("encrypted representation %q", a)
	}
	plain, err := box.Open(a)
	if err != nil || string(plain) != "geheim-van-de-afzender" {
		t.Fatalf("ontsleutelen: %q %v", plain, err)
	}

	other, _ := NewBox("een-heel-ander-relay-secret-van-32-tekens")
	if _, err := other.Open(a); err == nil {
		t.Fatal("decryption succeeded with another RELAY_SECRET")
	}
	tampered := a[:len(a)-2] + "AA"
	if _, err := box.Open(tampered); err == nil {
		t.Fatal("modified ciphertext accepted")
	}
	for _, bad := range []string{"", "geheim", "v1:", "v1:!!!", "v2:" + a[3:]} {
		if _, err := box.Open(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestNames(t *testing.T) {
	re := regexp.MustCompile(`^woo-nl-[0-9a-f]{16}$`)
	name, err := NewName("woo-nl")
	if err != nil || !re.MatchString(name) || !ValidName(name) {
		t.Fatalf("NewName: %q %v", name, err)
	}
	for _, bad := range []string{"", "Woo", "-woo", "woo nl", "woo/nl", strings.Repeat("a", 47)} {
		if _, err := NewName(bad); err == nil {
			t.Errorf("accepted short name %q", bad)
		}
	}
	if long, err := NewName(strings.Repeat("a", 46)); err != nil || len(long) != 63 || !ValidName(long) {
		t.Errorf("longest short name: %q %v", long, err)
	}

	renewed := RenewName(name)
	if renewed == name || !re.MatchString(renewed) {
		t.Errorf("RenewName(%q) = %q", name, renewed)
	}
	// An imported name without a random part keeps its readable part.
	if got := RenewName("woocommerce-nl"); !regexp.MustCompile(`^woocommerce-nl-[0-9a-f]{16}$`).MatchString(got) {
		t.Errorf("RenewName without random suffix: %q", got)
	}
	if got := RenewName(strings.Repeat("b", 63)); len(got) != 63 || !ValidName(got) {
		t.Errorf("RenewName with a long name: %q", got)
	}
}

func TestValidation(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.Local)
	base := Input{Target: "https://app.example.nl/webhooks/x", Enabled: true}

	row, fe := validate(base, nil, now, false)
	if len(fe) != 0 {
		t.Fatalf("minimal source refused: %v", fe)
	}
	if row.Mode != store.ModeQueue || strings.Join(row.Methods, ",") != "GET,POST,PUT,PATCH,DELETE" || row.MirrorTimeout != 5*time.Second {
		t.Fatalf("standaardwaarden: %+v", row)
	}

	bad := map[string]func(*Input){
		"target":                func(i *Input) { i.Target = "" },
		"target ":               func(i *Input) { i.Target = "ftp://x.test" },
		"target  ":              func(i *Input) { i.Target = "https://user:pw@x.test/a" },
		"target   ":             func(i *Input) { i.Target = "https://x.test/a?token=1" },
		"target    ":            func(i *Input) { i.Target = "https://x.test/a#frag" },
		"mode":                  func(i *Input) { i.Mode = "direct" },
		"methods":               func(i *Input) { i.Methods = []string{"POST", "TRACE"} },
		"id_header":             func(i *Input) { i.IDHeader = "X Id" },
		"response_status":       func(i *Input) { i.ResponseStatus = "500" },
		"response_status ":      func(i *Input) { i.ResponseStatus = "abc" },
		"response_body":         func(i *Input) { i.ResponseStatus = "204"; i.ResponseBody = "x" },
		"response_content_type": func(i *Input) { i.ResponseContentType = "geen type" },
		"verify_type":           func(i *Input) { i.VerifyType = "md5" },
		"verify_header":         func(i *Input) { i.VerifyType = "token"; i.VerifySecret = "s" },
		"verify_secret":         func(i *Input) { i.VerifyType = "token"; i.VerifyHeader = "X-Token" },
		"verify_encoding":       func(i *Input) { i.VerifyType = "hmac_sha256"; i.VerifyHeader = "X-Sig"; i.VerifySecret = "s" },
		"mirror_target":         func(i *Input) { i.MirrorTarget = i.Target; i.MirrorUntil = "2026-12-05 12:00" },
		"mirror_until":          func(i *Input) { i.MirrorTarget = "https://dev.example.nl" },
		"mirror_until ":         func(i *Input) { i.MirrorTarget = "https://dev.example.nl"; i.MirrorUntil = "2026-11-30 12:00" },
		"mirror_until  ":        func(i *Input) { i.MirrorTarget = "https://dev.example.nl"; i.MirrorUntil = "2027-01-01 12:01" },
		"mirror_until   ":       func(i *Input) { i.MirrorTarget = "https://dev.example.nl"; i.MirrorUntil = "volgende week" },
		"mirror_timeout":        func(i *Input) { i.MirrorTimeout = "31s" },
	}
	for field, change := range bad {
		in := base
		change(&in)
		field = strings.TrimSpace(field)
		if _, fe := validate(in, nil, now, false); fe[field] == "" {
			t.Errorf("expected field error for %s, got %v", field, fe)
		}
	}

	ok := base
	ok.MirrorTarget, ok.MirrorUntil, ok.MirrorTimeout = "https://dev.example.nl/hooks/", "2026-12-31T12:00", "3"
	row, fe = validate(ok, nil, now, false)
	if len(fe) != 0 || row.MirrorTarget != "https://dev.example.nl/hooks" || row.MirrorTimeout != 3*time.Second ||
		row.MirrorUntil != time.Date(2026, 12, 31, 12, 0, 0, 0, time.Local).Unix() {
		t.Fatalf("valid mirror: %+v %v", row, fe)
	}

	// An expired mirror must not block editing other fields, but setting a
	// new end time in the past is refused.
	expired := row
	expired.MirrorUntil = now.Add(-time.Hour).Unix()
	edit := ok
	edit.MirrorUntil = time.Unix(expired.MirrorUntil, 0).Format("2006-01-02T15:04")
	edit.Target = "https://app.example.nl/webhooks/y"
	if _, fe := validate(edit, &expired, now, false); len(fe) != 0 {
		t.Errorf("cannot edit a source with an expired mirror: %v", fe)
	}

	// A stored secret makes the field optional when editing.
	withSecret := store.Source{VerifyType: "token", VerifyHeader: "X-Token", VerifySecretEnc: "v1:xxx"}
	in := base
	in.VerifyType, in.VerifyHeader = "token", "X-Token"
	if _, fe := validate(in, &withSecret, now, false); len(fe) != 0 {
		t.Errorf("empty secret field with an existing secret: %v", fe)
	}
}

func TestValidateSeeds(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.Local)
	off := false
	good := []config.SourceSeed{
		{Name: "woocommerce-nl", Target: "https://in.example.nl/woo", IDHeader: "X-WC-Webhook-Delivery-ID"},
		{Name: "vast", Target: "https://in.example.nl/v", ResponseBody: "TRUE", Enabled: &off},
		{Name: "verlopen", Target: "https://in.example.nl/m", MirrorTarget: "https://dev.example.nl", MirrorUntil: "2026-01-01 00:00"},
		{Name: "unsigned", Target: "https://in.example.nl", VerifyType: VerifyNone},
	}
	if err := ValidateSeeds(good, now); err != nil {
		t.Fatalf("valid sources refused: %v", err)
	}
	if in := FromSeed(good[1]); in.Enabled {
		t.Error("enabled: false was ignored")
	}
	bad := []config.SourceSeed{
		{Name: "Hoofdletter", Target: "https://in.example.nl"},
		{Name: "dubbel", Target: "https://in.example.nl"},
		{Name: "dubbel", Target: "https://in.example.nl"},
		{Name: "geheimloos", Target: "https://in.example.nl", VerifyType: "token", VerifyHeader: "X-T"},
	}
	err := ValidateSeeds(bad, now)
	if err == nil {
		t.Fatal("invalid sources accepted")
	}
	for _, want := range []string{"Hoofdletter", "duplicate name", "verify_secret"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("message is missing %q: %v", want, err)
		}
	}
}
