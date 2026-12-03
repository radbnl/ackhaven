// Package debugsend sends one stored event once to an address chosen by the
// administrator, for debugging. It only reads the event: there is no code
// path here that updates the events table.
package debugsend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"relay/internal/forward"
	"relay/internal/store"
)

const (
	timeout      = 15 * time.Second
	maxBodyBytes = 64 * 1024
)

// ErrRefused wraps every reason why an address is not allowed.
var ErrRefused = errors.New("address refused")

var methods = map[string]bool{"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true}

type Options struct {
	URL          string
	WithPath     bool // append the event's original path and query
	WithHeaders  bool // send the original headers
	StripSecrets bool // leave out Authorization, Cookie and signature headers of the sender
	Method       string
	IP           string // for audit_log
}

type Result struct {
	URL        string
	StatusCode int
	DurationMs int64
	Header     http.Header
	Body       []byte
	Truncated  bool
	Err        string
}

type Sender struct {
	st     *store.Store
	hosts  []string
	secret []byte
	now    func() time.Time
	client *http.Client
}

func New(st *store.Store, allowedHosts []string, relaySecret []byte, now func() time.Time) *Sender {
	return &Sender{st: st, hosts: allowedHosts, secret: relaySecret, now: now, client: forward.NewClient(timeout, false)}
}

// Enabled is false when debug_allowed_hosts is empty: the feature is off.
func (s *Sender) Enabled() bool { return len(s.hosts) > 0 }

func (s *Sender) Hosts() []string { return s.hosts }

// Check parses raw and accepts it only when the parsed URL is http(s),
// carries no user info and its host (with optional port) is exactly in the
// list. The returned URL is the one that gets called: nothing is parsed twice.
func (s *Sender) Check(raw string) (*url.URL, error) {
	if !s.Enabled() {
		return nil, fmt.Errorf("%w: manual sending is disabled (debug_allowed_hosts is empty)", ErrRefused)
	}
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid URL", ErrRefused)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("%w: only http and https are allowed", ErrRefused)
	}
	if u.User != nil || u.Opaque != "" {
		return nil, fmt.Errorf("%w: the URL cannot contain a username or password", ErrRefused)
	}
	host := strings.ToLower(u.Host)
	for _, allowed := range s.hosts {
		if host != "" && host == allowed {
			u.Fragment, u.RawFragment = "", ""
			return u, nil
		}
	}
	return nil, fmt.Errorf("%w: host %q is not in debug_allowed_hosts", ErrRefused, u.Host)
}

// Send does the one attempt and records it in debug_log and audit_log. A
// refused address is recorded in audit_log only.
func (s *Sender) Send(ctx context.Context, eventRowID int64, o Options) (Result, error) {
	ev, err := s.st.Event(ctx, eventRowID, -1)
	if err != nil {
		return Result{}, err
	}
	audit := store.Audit{At: s.now().Unix(), IP: o.IP, Source: ev.Source}
	refuse := func(err error) (Result, error) {
		audit.Action, audit.Details = "manual send refused", fmt.Sprintf("event %d: %s", ev.ID, strings.TrimPrefix(err.Error(), ErrRefused.Error()+": "))
		s.st.AddAudit(ctx, audit)
		return Result{}, err
	}
	u, err := s.Check(o.URL)
	if err != nil {
		return refuse(err)
	}
	method := strings.ToUpper(strings.TrimSpace(o.Method))
	if method == "" {
		method = ev.Method
	} else if !methods[method] {
		return refuse(fmt.Errorf("%w: method %q is not allowed", ErrRefused, method))
	}
	verifyHeader := ""
	if o.StripSecrets {
		list, err := s.st.ListSources(ctx)
		if err != nil {
			return Result{}, err
		}
		{
			for _, src := range list {
				if src.Name == ev.Source {
					verifyHeader = src.VerifyHeader
				}
			}
		}
	}
	p := forward.Params{
		Kind: forward.Debug, Target: u.String(), AppendPath: o.WithPath, Method: method, Path: ev.Path, Query: ev.Query,
		Headers: ev.Headers, SkipOriginalHeaders: !o.WithHeaders, Body: ev.Body, Source: ev.Source, EventID: ev.EventID, EventType: ev.EventType,
		Attempt: max(ev.Attempts, 1), ReceivedAt: ev.ReceivedAt, Secret: s.secret,
	}
	if o.StripSecrets {
		p.Drop = func(name string) bool { return forward.SensitiveHeader(name, verifyHeader) }
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := forward.NewRequest(rctx, p)
	if err != nil {
		return refuse(fmt.Errorf("%w: %v", ErrRefused, err))
	}
	res := Result{URL: req.URL.String()}
	started := time.Now()
	resp, err := s.client.Do(req)
	if err != nil {
		res.Err = forward.SafeError(err)
	} else {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
		resp.Body.Close()
		if len(body) > maxBodyBytes {
			body, res.Truncated = body[:maxBodyBytes], true
		}
		res.StatusCode, res.Header, res.Body = resp.StatusCode, resp.Header, body
	}
	res.DurationMs = time.Since(started).Milliseconds()

	audit.Action = "manually sent"
	audit.Details = fmt.Sprintf("event %d to %s://%s%s; status %d", ev.ID, req.URL.Scheme, req.URL.Host, req.URL.EscapedPath(), res.StatusCode)
	wctx, wcancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer wcancel()
	err = s.st.AddDebugLog(wctx, store.DebugEntry{EventRowID: ev.ID, At: s.now().Unix(), URL: res.URL, StatusCode: res.StatusCode, DurationMs: res.DurationMs, Error: res.Err}, audit)
	return res, err
}
