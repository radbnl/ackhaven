// Package forward builds every outgoing request. Real delivery, passthrough,
// the mirror copy and the manual (debug) send all go through NewRequest, so
// the header filter and the signature exist in exactly one place.
package forward

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// HeaderClientIP is the stored header in which the public listener records
// the address the request came from.
const HeaderClientIP = "x-relay-client-ip"

type Kind int

const (
	Deliver Kind = iota
	Mirror
	Debug
)

// Params is everything NewRequest needs. The callers differ only in what
// they put in here.
type Params struct {
	Kind Kind
	// Target is the base URL. It comes from the source settings (or, for a
	// debug send, from the checked address); never from the incoming request.
	Target string
	// AppendPath appends the event's sub-path and query to Target.
	AppendPath bool
	Method     string
	Path       string            // raw sub-path of the event
	Query      string            // raw query of the event, without "?"
	Headers    map[string]string // original headers, lower-case names
	// SkipOriginalHeaders sends no original header at all (debug option).
	SkipOriginalHeaders bool
	// Drop leaves out extra original headers (debug: secrets of the sender).
	Drop       func(name string) bool
	Body       []byte
	Source     string
	EventID    string
	EventType  string // optional; sent as X-Relay-Event-Type when known
	Attempt    int
	ReceivedAt int64
	Secret     []byte // key for X-Relay-Signature
}

var droppedHeaders = map[string]bool{
	"host": true, "content-length": true, "connection": true, "accept-encoding": true,
	"proxy-authorization": true, "proxy-authenticate": true, "proxy-connection": true, "keep-alive": true, "upgrade": true, "te": true, "trailer": true,
	"x-original-url": true, "x-rewrite-url": true, "x-http-method-override": true, "x-method-override": true,
	"forwarded": true, "transfer-encoding": true, "expect": true, "x-real-ip": true, "cdn-loop": true, "true-client-ip": true,
}

var droppedPrefixes = []string{"cf-", "x-forwarded-", "x-relay-"}

// Dropped reports whether an original header is never passed on.
func Dropped(name string) bool {
	name = strings.ToLower(name)
	if droppedHeaders[name] {
		return true
	}
	for _, p := range droppedPrefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// NewRequest builds the outgoing request. It never fails on odd stored
// header names or values: those are dropped or cleaned, so that an event
// cannot stay undeliverable for a purely local reason.
func NewRequest(ctx context.Context, p Params) (*http.Request, error) {
	u, err := buildURL(p)
	if err != nil {
		return nil, err
	}
	method := strings.ToUpper(strings.TrimSpace(p.Method))
	if !validToken(method) {
		return nil, errors.New("invalid method")
	}
	var body io.Reader = http.NoBody
	if len(p.Body) > 0 {
		body = bytes.NewReader(p.Body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, errors.New("could not build request")
	}
	req.URL = u

	if !p.SkipOriginalHeaders {
		for name, value := range p.Headers {
			name = strings.ToLower(strings.TrimSpace(name))
			if Dropped(name) || !validToken(name) || (p.Drop != nil && p.Drop(name)) {
				continue
			}
			if name == "cookie" {
				value = WithoutAdminCookies(value)
				if value == "" {
					continue
				}
			}
			req.Header.Set(name, CleanValue(value))
		}
	}
	if req.Header.Get("User-Agent") == "" {
		// An empty value stops net/http from adding its own User-Agent.
		req.Header.Set("User-Agent", "")
	}

	if ip := p.Headers[HeaderClientIP]; ip != "" {
		// Set by the public listener itself, never taken from the sender.
		req.Header.Set("X-Relay-Client-Ip", CleanValue(ip))
	}
	if p.EventType != "" {
		req.Header.Set("X-Relay-Event-Type", CleanValue(p.EventType))
	}
	eventID := CleanValue(p.EventID)
	req.Header.Set("X-Relay-Source", CleanValue(p.Source))
	req.Header.Set("X-Relay-Event-Id", eventID)
	req.Header.Set("X-Relay-Attempt", strconv.Itoa(p.Attempt))
	req.Header.Set("X-Relay-Received-At", time.Unix(p.ReceivedAt, 0).UTC().Format(time.RFC3339))
	req.Header.Set("X-Relay-Signature", Sign(p.Secret, eventID, p.Body))
	switch p.Kind {
	case Mirror:
		req.Header.Set("X-Relay-Mirror", "true")
	case Debug:
		req.Header.Set("X-Relay-Debug", "true")
	}
	mode := "delivery"
	switch p.Kind {
	case Mirror:
		mode = "mirror"
	case Debug:
		mode = "debug"
	}
	req.Header.Set("X-Relay-Mode", mode)
	req.Header.Set("X-Relay-Signature-V2", signatureV2(req, p.Body, p.Secret))
	return req, nil
}

// Sign returns hex(HMAC-SHA256(secret, eventID + "." + body)).
func Sign(secret []byte, eventID string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(eventID))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func buildURL(p Params) (*url.URL, error) {
	base, err := url.Parse(strings.TrimSpace(p.Target))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil || base.Opaque != "" {
		return nil, errors.New("invalid destination address")
	}
	u := *base
	u.Fragment, u.RawFragment = "", ""
	if !p.AppendPath {
		return &u, nil
	}
	// The sub-path and query are appended as raw text so that they arrive
	// byte for byte; url.URL only honours RawPath when it is a valid
	// encoding of Path, which holds for every path the public listener accepts.
	sub := p.Path
	// Older databases can contain plain spaces. net/url escapes those on output.
	if !ValidSubPath(strings.ReplaceAll(sub, " ", "_")) {
		return nil, errors.New("invalid event path")
	}
	if sub != "" && !strings.HasPrefix(sub, "/") {
		sub = "/" + sub
	}
	raw := strings.TrimRight(base.EscapedPath(), "/") + sub
	if decoded, err := url.PathUnescape(raw); err == nil {
		u.Path, u.RawPath = decoded, raw
	} else {
		u.Path, u.RawPath = raw, ""
	}
	query := cleanQuery(p.Query)
	switch {
	case base.RawQuery != "" && query != "":
		u.RawQuery = base.RawQuery + "&" + query
	case query != "":
		u.RawQuery = query
	}
	return &u, nil
}

// cleanQuery only repairs what could not have come in through this relay's
// own listener (rows from an older database): spaces and control characters.
func cleanQuery(q string) string {
	q = strings.TrimPrefix(q, "?")
	clean := true
	for i := 0; i < len(q); i++ {
		if q[i] <= ' ' || q[i] == 0x7f {
			clean = false
			break
		}
	}
	if clean {
		return q
	}
	var b strings.Builder
	for i := 0; i < len(q); i++ {
		switch c := q[i]; {
		case c == ' ':
			b.WriteString("%20")
		case c < ' ' || c == 0x7f:
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// WithoutAdminCookies prevents a browser on the same host's public port from
// persisting or forwarding the private console's cookies. Ports do not isolate cookies.
func WithoutAdminCookies(value string) string {
	var kept []string
	for _, part := range strings.Split(value, ";") {
		part = strings.TrimSpace(part)
		name, _, _ := strings.Cut(part, "=")
		name = strings.TrimSpace(name)
		if part != "" && !strings.EqualFold(name, "relay_session") && !strings.EqualFold(name, "relay_login") {
			kept = append(kept, part)
		}
	}
	return strings.Join(kept, "; ")
}

// CleanValue removes CR, LF, NUL and the other control characters that
// net/http refuses in a header value.
func CleanValue(v string) string {
	clean := true
	for i := 0; i < len(v); i++ {
		if (v[i] < ' ' && v[i] != '\t') || v[i] == 0x7f {
			clean = false
			break
		}
	}
	if clean {
		return strings.TrimSpace(v)
	}
	var b strings.Builder
	for i := 0; i < len(v); i++ {
		if c := v[i]; (c >= ' ' || c == '\t') && c != 0x7f {
			b.WriteByte(c)
		}
	}
	return strings.TrimSpace(b.String())
}

// ValidToken reports whether s is an HTTP token (header name or method).
func ValidToken(s string) bool { return validToken(s) }

func validToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

// NewClient returns a client for outgoing requests: no redirects, no proxy
// from the environment and no transparent compression, so the target sees
// exactly the headers built by NewRequest. Without keep-alive every attempt
// is one connection and one request, and the transport never silently
// repeats a request on a stale connection.
func NewClient(timeout time.Duration, keepAlive bool) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy:               nil,
			DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			TLSHandshakeTimeout: 10 * time.Second,
			DisableCompression:  true,
			DisableKeepAlives:   !keepAlive,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     60 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// SafeError turns a transport error into text for last_error without the
// URL: net/http puts the full URL, query included, in its error messages.
func SafeError(err error) string {
	if err == nil {
		return ""
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		if ue.Timeout() {
			return "timeout: destination did not respond within the time limit"
		}
		err = ue.Err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout: destination did not respond within the time limit"
	}
	return Truncate("connection error: "+err.Error(), 300)
}

// Truncate cuts s to at most n bytes on a rune boundary and makes it valid
// UTF-8, so it can be stored and shown as text.
func Truncate(s string, n int) string {
	s = strings.ToValidUTF8(s, "�")
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !isRuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func isRuneStart(b byte) bool { return b&0xC0 != 0x80 }

var secretWords = []string{"signature", "hmac", "token", "secret", "auth", "apikey", "api-key", "password"}

// SensitiveHeader identifies sender credentials that a secondary destination should omit.
func SensitiveHeader(name, verifyHeader string) bool {
	if name == "cookie" || (verifyHeader != "" && name == strings.ToLower(verifyHeader)) {
		return true
	}
	for _, w := range secretWords {
		if strings.Contains(name, w) {
			return true
		}
	}
	return false
}
