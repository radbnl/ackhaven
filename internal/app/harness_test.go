package app_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/cli"
	"relay/internal/config"
	"relay/internal/source"
	"relay/internal/store"
)

const testSecret = "test-relay-secret-0123456789-abcdefghij"

// clock is the injected time source. It only moves when a test says so, so
// no test ever waits for a real backoff.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock {
	return &clock{t: time.Date(2026, 12, 1, 12, 0, 0, 0, time.Local)}
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type settings struct {
	mirrorLen int
	maxBody   int64
	extraYAML string
	env       map[string]string
	diskFree  func(string) (uint64, error)
}

type option func(*settings)

func withMaxBody(n int64) option       { return func(s *settings) { s.maxBody = n } }
func withYAML(extra string) option     { return func(s *settings) { s.extraYAML += extra + "\n" } }
func withEnv(key, value string) option { return func(s *settings) { s.env[key] = value } }
func withDiskFree(fn func(string) (uint64, error)) option {
	return func(s *settings) { s.diskFree = fn }
}

// harness runs the real wiring: the real listeners on 127.0.0.1:0, a
// database file in a temporary directory and the injected clock.
type harness struct {
	t       *testing.T
	set     settings
	cfgPath string
	clock   *clock
	logs    *syncBuffer
	app     *app.App
	client  *http.Client
}

func start(t *testing.T, opts ...option) *harness {
	t.Helper()
	h := &harness{
		t:     t,
		set:   settings{maxBody: 1 << 20, env: map[string]string{"RELAY_SECRET": testSecret}},
		clock: newClock(),
		logs:  &syncBuffer{},
		client: &http.Client{
			Timeout:       15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	for _, o := range opts {
		o(&h.set)
	}
	dir := t.TempDir()
	h.cfgPath = filepath.Join(dir, "config.yaml")
	yaml := fmt.Sprintf(`listen: "127.0.0.1:0"
admin_listen: "127.0.0.1:0"
db_path: %q
deliver_timeout: 5s
passthrough_timeout: 5s
backoff: [60s, 300s]
max_body_bytes: %d
%s`, filepath.Join(dir, "relay.sqlite"), h.set.maxBody, h.set.extraYAML)
	writeFile(t, h.cfgPath, yaml)
	h.boot()
	t.Cleanup(h.stop)
	return h
}

func (h *harness) getenv(key string) string { return h.set.env[key] }

func (h *harness) boot() {
	h.t.Helper()
	cfg, err := config.Load(h.cfgPath, h.getenv)
	if err != nil {
		h.t.Fatalf("load configuration: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		h.t.Fatal(err)
	}
	disk := h.set.diskFree
	if disk == nil {
		disk = func(string) (uint64, error) { return 10 << 30, nil }
	}
	var adminLn net.Listener
	if cfg.AdminPasswordHash != "" {
		if adminLn, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			h.t.Fatal(err)
		}
	}
	a, err := app.New(context.Background(), cfg, app.Options{
		AdminListener:  adminLn,
		MirrorQueueLen: h.set.mirrorLen,
		Log:            slog.New(slog.NewJSONHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Now:            h.clock.Now,
		PollInterval:   10 * time.Millisecond,
		JanitorTick:    10 * time.Millisecond,
		HealthCacheTTL: -1,
		DiskFree:       disk,
		PublicListener: ln,
	})
	if err != nil {
		ln.Close()
		h.t.Fatalf("build application: %v", err)
	}
	if err := a.Start(); err != nil {
		h.t.Fatalf("start application: %v", err)
	}
	h.app = a
}

func (h *harness) stop() {
	if h.app == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.app.Shutdown(ctx); err != nil {
		h.t.Errorf("shutdown: %v", err)
	}
	h.app = nil
}

// restart shuts the relay down and starts a new instance on the same
// database file, like a container restart.
func (h *harness) restart() {
	h.t.Helper()
	h.stop()
	h.boot()
}

func (h *harness) url(path string) string { return "http://" + h.app.PublicAddr() + path }

func (h *harness) addSource(in source.Input) *source.Source {
	h.t.Helper()
	in.Enabled = true
	src, fe, err := h.app.Sources().Create(context.Background(), in, source.Actor{IP: "test"})
	if err != nil || len(fe) > 0 {
		h.t.Fatalf("create source %q: %v %v", in.Name, err, fe)
	}
	return src
}

// send does one request against the public listener.
func (h *harness) send(method, path string, header http.Header, body []byte) (*http.Response, []byte) {
	h.t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, h.url(path), rd)
	if err != nil {
		h.t.Fatal(err)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	return h.do(req)
}

func (h *harness) do(req *http.Request) (*http.Response, []byte) {
	h.t.Helper()
	resp, err := h.client.Do(req)
	if err != nil {
		h.t.Fatalf("%s %s: %v", req.Method, req.URL.Path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		h.t.Fatalf("read response: %v", err)
	}
	return resp, b
}

type ack struct {
	OK        bool   `json:"ok"`
	EventID   string `json:"event_id"`
	Duplicate bool   `json:"duplicate"`
}

// post sends a webhook that must be accepted and returns the acknowledgement.
func (h *harness) post(path string, header http.Header, body []byte) ack {
	h.t.Helper()
	resp, b := h.send(http.MethodPost, path, header, body)
	if resp.StatusCode != http.StatusOK {
		h.t.Fatalf("POST %s: status %d, body %s", path, resp.StatusCode, b)
	}
	var a ack
	if err := json.Unmarshal(b, &a); err != nil {
		h.t.Fatalf("POST %s: non-JSON response: %s", path, b)
	}
	if !a.OK || a.EventID == "" {
		h.t.Fatalf("POST %s: unexpected response %s", path, b)
	}
	return a
}

// raw sends a request line exactly as given over a bare TCP connection,
// because every HTTP client would normalise the path first.
func (h *harness) raw(method, target string) int {
	h.t.Helper()
	conn, err := net.DialTimeout("tcp", h.app.PublicAddr(), 5*time.Second)
	if err != nil {
		h.t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	fmt.Fprintf(conn, "%s %s HTTP/1.1\r\nHost: relay.test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", method, target)
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		h.t.Fatalf("%s %q: no response: %v", method, target, err)
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		h.t.Fatalf("%s %q: unreadable status line %q", method, target, line)
	}
	code, _ := strconv.Atoi(fields[1])
	return code
}

func (h *harness) events(sourceName string) []*store.Event {
	h.t.Helper()
	list, err := h.app.Store().ListEvents(context.Background(), store.EventFilter{Source: sourceName, Limit: 1000})
	if err != nil {
		h.t.Fatal(err)
	}
	return list
}

// event returns the stored event with this textual ID, body included.
func (h *harness) event(sourceName, eventID string) *store.Event {
	h.t.Helper()
	for _, ev := range h.events(sourceName) {
		if ev.EventID == eventID {
			full, err := h.app.Store().Event(context.Background(), ev.ID, -1)
			if err != nil {
				h.t.Fatal(err)
			}
			return full
		}
	}
	h.t.Fatalf("event %q from source %q is missing from the database", eventID, sourceName)
	return nil
}

func (h *harness) waitStatus(sourceName, eventID, status string) *store.Event {
	h.t.Helper()
	var ev *store.Event
	eventually(h.t, fmt.Sprintf("event %s reaches status %s", eventID, status), func() bool {
		ev = h.event(sourceName, eventID)
		return ev.Status == status
	})
	return ev
}

func (h *harness) waitAttempts(sourceName, eventID string, attempts int) *store.Event {
	h.t.Helper()
	var ev *store.Event
	eventually(h.t, fmt.Sprintf("event %s reaches %d attempts", eventID, attempts), func() bool {
		ev = h.event(sourceName, eventID)
		return ev.Attempts >= attempts
	})
	return ev
}

// cli runs a subcommand in-process on the same configuration and database
// file. It gets its own database handles, exactly like a separate process.
func (h *harness) cli(args ...string) (stdout, stderr string, code int) {
	h.t.Helper()
	var out, errOut bytes.Buffer
	code = cli.Run(cli.Env{
		Args:   append([]string{"--config", h.cfgPath}, args...),
		Stdin:  strings.NewReader(""),
		Stdout: &out,
		Stderr: &errOut,
		Getenv: h.getenv,
		Now:    h.clock.Now,
	})
	return out.String(), errOut.String(), code
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after 15 seconds: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// never checks that something does not happen during a good number of poll
// rounds of the deliverers (the poll interval in tests is 10 ms).
func never(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if cond() {
			t.Fatalf("unexpected outcome: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// recorded is one request as the fake target received it.
type recorded struct {
	Method string
	URI    string // raw request target
	Host   string
	Header http.Header
	Body   []byte
}

type reply struct {
	Status      int
	Body        string
	ContentType string
	Location    string
}

// portal is the fake target: it records every request and answers the way
// the test tells it to. The same type serves as mirror and debug target.
type portal struct {
	t   *testing.T
	srv *httptest.Server

	mu      sync.Mutex
	reqs    []recorded
	respond func(n int, r recorded) reply
	down    bool
	refused int
	block   chan struct{}
}

func newPortal(t *testing.T) *portal {
	p := &portal{t: t}
	p.srv = httptest.NewServer(http.HandlerFunc(p.handle))
	t.Cleanup(func() {
		p.Release()
		p.srv.Close()
	})
	return p
}

func (p *portal) URL() string { return p.srv.URL }

// Host is host:port, the form used in debug_allowed_hosts.
func (p *portal) Host() string { return strings.TrimPrefix(p.srv.URL, "http://") }

func (p *portal) handle(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	p.mu.Lock()
	if p.down {
		p.refused++
		p.mu.Unlock()
		// Offline: drop the connection without an answer.
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				conn.Close()
			}
		}
		return
	}
	rec := recorded{Method: r.Method, URI: r.RequestURI, Host: r.Host, Header: r.Header.Clone(), Body: body}
	p.reqs = append(p.reqs, rec)
	n := len(p.reqs)
	respond, block := p.respond, p.block
	p.mu.Unlock()

	if block != nil {
		select {
		case <-block:
		case <-r.Context().Done():
			return
		}
	}
	rep := reply{Status: http.StatusOK, Body: "OK"}
	if respond != nil {
		rep = respond(n, rec)
	}
	if rep.ContentType != "" {
		w.Header().Set("Content-Type", rep.ContentType)
	}
	if rep.Location != "" {
		w.Header().Set("Location", rep.Location)
	}
	w.WriteHeader(rep.Status)
	io.WriteString(w, rep.Body)
}

func (p *portal) Respond(fn func(n int, r recorded) reply) {
	p.mu.Lock()
	p.respond = fn
	p.mu.Unlock()
}

func (p *portal) SetStatus(status int, body string) {
	p.Respond(func(int, recorded) reply { return reply{Status: status, Body: body} })
}

// SetDown makes the portal unreachable (true) or reachable again (false).
func (p *portal) SetDown(down bool) {
	p.mu.Lock()
	p.down = down
	p.mu.Unlock()
}

// Block makes every handler hang until Release is called.
func (p *portal) Block() {
	p.mu.Lock()
	if p.block == nil {
		p.block = make(chan struct{})
	}
	p.mu.Unlock()
}

func (p *portal) Release() {
	p.mu.Lock()
	if p.block != nil {
		close(p.block)
		p.block = nil
	}
	p.mu.Unlock()
}

func (p *portal) Requests() []recorded {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]recorded(nil), p.reqs...)
}

func (p *portal) Count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.reqs)
}

// Refused counts the connections dropped while the portal was down.
func (p *portal) Refused() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.refused
}

// WaitFor waits until at least n requests have arrived.
func (p *portal) WaitFor(n int) []recorded {
	p.t.Helper()
	eventually(p.t, fmt.Sprintf("%d requests at destination (currently %d)", n, p.Count()), func() bool { return p.Count() >= n })
	return p.Requests()
}
