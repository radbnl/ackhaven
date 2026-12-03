package forward

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"
)

func build(t *testing.T, p Params) (target, host string, header map[string][]string) {
	t.Helper()
	req, err := NewRequest(context.Background(), p)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	return req.URL.RequestURI(), req.URL.Host, req.Header
}

func TestURLIsBuiltFromRawParts(t *testing.T) {
	cases := []struct {
		target, path, query, want string
	}{
		{"https://in.example.nl", "", "", "/"},
		{"https://in.example.nl/", "", "", "/"},
		{"https://in.example.nl/hooks", "", "", "/hooks"},
		{"https://in.example.nl/hooks/", "/a/b", "x=1", "/hooks/a/b?x=1"},
		{"https://in.example.nl/hooks", "/a%2Fb", "", "/hooks/a%2Fb"},
		{"https://in.example.nl/hooks", "/a%2fb", "", "/hooks/a%2fb"},
		{"https://in.example.nl/hooks", "/%41~b@c:d+e,f=g", "", "/hooks/%41~b@c:d+e,f=g"},
		{"https://in.example.nl/hooks", "/x", "a=1&a=2&b=%20c+d&&e", "/hooks/x?a=1&a=2&b=%20c+d&&e"},
		{"https://in.example.nl/hooks", "/x/", "", "/hooks/x/"},
		{"https://in.example.nl/hooks", "zonder-slash", "?a=1", "/hooks/zonder-slash?a=1"},
		{"https://in.example.nl/hooks", "/met spatie", "a b", "/hooks/met%20spatie?a%20b"},
	}
	for _, c := range cases {
		got, host, _ := build(t, Params{Target: c.target, AppendPath: true, Method: "POST", Path: c.path, Query: c.query})
		if got != c.want || host != "in.example.nl" {
			t.Errorf("%s + %q + %q: %s at %s, expected %s", c.target, c.path, c.query, got, host, c.want)
		}
	}
}

func TestDebugTargetWithoutAndWithPath(t *testing.T) {
	p := Params{Kind: Debug, Target: "http://dev.example.nl:8000/inbox?token=1", Method: "POST", Path: "/orders", Query: "x=2"}
	if got, _, _ := build(t, p); got != "/inbox?token=1" {
		t.Errorf("without original path: %s", got)
	}
	p.AppendPath = true
	if got, _, _ := build(t, p); got != "/inbox/orders?token=1&x=2" {
		t.Errorf("with original path: %s", got)
	}
}

func TestInvalidTargetsAreRefused(t *testing.T) {
	for _, target := range []string{"", "ftp://x.test", "//x.test/a", "http://user:pw@x.test", "http://", "mailto:a@b.nl", "/alleen/pad"} {
		if _, err := NewRequest(context.Background(), Params{Target: target, Method: "POST"}); err == nil {
			t.Errorf("accepted destination %q", target)
		}
	}
	if _, err := NewRequest(context.Background(), Params{Target: "http://x.test", Method: "GE T"}); err == nil {
		t.Error("accepted invalid method")
	}
}

func TestHeaderFilterAndRelayHeaders(t *testing.T) {
	body := []byte(`{"a":1}`)
	original := map[string]string{
		"content-type": "application/json", "x-custom": "blijft", "user-agent": "Afzender/1",
		"host": "hooks.example.nl", "content-length": "7", "connection": "keep-alive", "accept-encoding": "gzip",
		"transfer-encoding": "chunked", "expect": "100-continue", "x-real-ip": "1.2.3.4", "cdn-loop": "cloudflare",
		"true-client-ip": "1.2.3.4", "cf-ray": "abc", "cf-connecting-ip": "1.2.3.4", "x-forwarded-for": "1.2.3.4",
		"x-forwarded-proto": "https", "x-relay-signature": "vals", "x-relay-anything": "x",
		"x-evil":           "a\r\nX-Injected: 1\x00",
		"ongeldige naam":   "x",
		"x-authorization":  "geheim",
		"X-Mixed-Case-Key": "ook goed",
	}
	p := Params{
		Kind: Mirror, Target: "http://x.test", AppendPath: true, Method: "post", Headers: original, Body: body,
		Source: "shop", EventID: "evt-1", Attempt: 3, Secret: []byte("sleutel"),
		ReceivedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Unix(),
		Drop:       func(name string) bool { return name == "x-authorization" },
	}
	req, err := NewRequest(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if req.Method != "POST" {
		t.Errorf("methode %q", req.Method)
	}
	want := map[string]string{
		"Content-Type": "application/json", "X-Custom": "blijft", "User-Agent": "Afzender/1",
		"X-Mixed-Case-Key": "ook goed", "X-Evil": "aX-Injected: 1",
		"X-Relay-Source": "shop", "X-Relay-Event-Id": "evt-1", "X-Relay-Attempt": "3",
		"X-Relay-Received-At": "2026-12-01T00:00:00Z", "X-Relay-Mirror": "true",
		"X-Relay-Signature": Sign([]byte("sleutel"), "evt-1", body),
		"X-Relay-Mode":      "mirror", "X-Relay-Signature-V2": "4fc9878badfe4c6c5550c60f396b8afad2b31f186833b245df3960dc08311f17",
	}
	for name, v := range want {
		if got := req.Header.Get(name); got != v {
			t.Errorf("header %s = %q, expected %q", name, got, v)
		}
	}
	if len(req.Header) != len(want) {
		t.Errorf("forwarded %d headers, expected %d: %v", len(req.Header), len(want), req.Header)
	}
	if req.ContentLength != int64(len(body)) {
		t.Errorf("Content-Length %d", req.ContentLength)
	}

	// Without an original User-Agent net/http must not invent one.
	req, _ = NewRequest(context.Background(), Params{Target: "http://x.test", Method: "GET", SkipOriginalHeaders: true, Headers: original})
	if v, ok := req.Header["User-Agent"]; !ok || len(v) != 1 || v[0] != "" {
		t.Errorf("expected empty User-Agent, got %q", v)
	}
	if req.Header.Get("X-Custom") != "" || req.Header.Get("X-Relay-Mirror") != "" || req.Header.Get("X-Relay-Debug") != "" {
		t.Errorf("unexpected headers: %v", req.Header)
	}
}

// A fixed vector, so the Laravel side can be checked against the same value.
func TestSignatureVector(t *testing.T) {
	// hex(HMAC-SHA256("0123456789abcdef0123456789abcdef", `evt_123.{"hello":"world"}`)),
	// computed independently with Python's hmac module.
	const want = "1f15ac3894f45007658fee0ee04a64fba1e1058d74f977a3e5fbd11f6621b757"
	got := Sign([]byte("0123456789abcdef0123456789abcdef"), "evt_123", []byte(`{"hello":"world"}`))
	if got != want {
		t.Fatalf("signature %q, expected %q", got, want)
	}
	if got == Sign([]byte("0123456789abcdef0123456789abcdef"), "evt_124", []byte(`{"hello":"world"}`)) {
		t.Fatal("signature is independent of the event ID")
	}
	if got == Sign([]byte("0123456789abcdef0123456789abcdef"), "evt_123", []byte(`{"hello":"world!"}`)) {
		t.Fatal("signature is independent of the body")
	}
}

func TestSafeErrorHidesTheURL(t *testing.T) {
	err := &url.Error{Op: "Post", URL: "https://in.example.nl/hooks?token=GEHEIM", Err: errors.New("dial tcp 10.0.0.5:443: connect: connection refused")}
	got := SafeError(err)
	if strings.Contains(got, "GEHEIM") || strings.Contains(got, "hooks") {
		t.Fatalf("URL appeared in the error message: %q", got)
	}
	if !strings.Contains(got, "connection refused") {
		t.Fatalf("missing cause: %q", got)
	}
}

func TestTruncateKeepsValidUTF8(t *testing.T) {
	s := strings.Repeat("é", 200) // 400 bytes
	got := Truncate(s, 301)
	if len(got) != 300 || !strings.HasSuffix(got, "é") {
		t.Fatalf("truncated to %d bytes: %q", len(got), got[len(got)-4:])
	}
	if got := Truncate("ab\xffcd", 10); got != "ab�cd" {
		t.Fatalf("invalid UTF-8 still present: %q", got)
	}
}
