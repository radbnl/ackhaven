// Package public is the public listener: GET /health and /in/{source}. It
// routes on the raw path itself, because http.ServeMux would answer ".." and
// "//" with a redirect to the cleaned path instead of 400.
package public

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"relay/internal/forward"
	"relay/internal/source"
	"relay/internal/store"
)

// MinFreeBytes is the free disk space below which /health reports 503.
const MinFreeBytes = 200 << 20

const (
	maxEventIDLength = 190
	storeTimeout     = 10 * time.Second
)

// Waker wakes the deliverer of a source.
type Waker interface{ Wake(sourceID int64) }

// Mirror receives a copy of every newly accepted request. It must never block.
type Mirror interface {
	Enqueue(src *source.Source, ev *store.Event)
}

type Options struct {
	Sources                                *source.Registry
	Store                                  *store.Store
	Waker                                  Waker
	Mirror                                 Mirror // nil: no mirroring
	Client                                 *http.Client
	RelaySecret                            []byte
	MaxActiveReceives                      int
	RequireSourceVerification              bool
	MaxSourcePendingBytes, MaxPendingBytes int64
	MaxBodyBytes                           int64
	PassthroughTimeout                     time.Duration
	DataDir                                string
	DiskFree                               func(dir string) (uint64, error)
	HealthCacheTTL                         time.Duration
	TrustedProxies                         []netip.Prefix
	Now                                    func() time.Time
	Log                                    *slog.Logger
}

type Handler struct {
	o Options

	slots         chan struct{}
	gateMu        sync.Mutex
	intake        IntakeStats // protected by gateMu
	gates         map[int64]*sourceGate
	diskMu        sync.Mutex
	healthMu      sync.Mutex
	healthChecked time.Time
	healthProblem string
}

func NewHandler(o Options) *Handler {
	if o.MaxActiveReceives <= 0 {
		o.MaxActiveReceives = 4
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Handler{o: o, intake: IntakeStats{StartedAt: o.Now().Unix(), Limit: o.MaxActiveReceives}, slots: make(chan struct{}, o.MaxActiveReceives), gates: make(map[int64]*sourceGate)}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox; default-src 'none'; frame-ancestors 'none'")
	w.Header().Set("Referrer-Policy", "no-referrer")
	path := r.URL.EscapedPath()
	switch {
	case path == "/health":
		h.health(w, r)
	case strings.HasPrefix(path, "/in/"):
		h.receive(w, r, path[len("/in/"):])
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

type healthBody struct {
	OK        bool   `json:"ok"`
	Pending   int64  `json:"pending"`
	OldestAge int64  `json:"oldest_age_seconds"`
	Error     string `json:"error,omitempty"`
}

// health only tests the relay itself: database writable and enough disk
// space. It never touches the target or a mirror target.
func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	// Not tied to the client: an aborted request must not make the write
	// probe fail and so mark a healthy relay as broken.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
	defer cancel()
	now := h.o.Now()
	if problem := h.probe(ctx, now); problem != "" {
		writeJSON(w, http.StatusServiceUnavailable, healthBody{Error: problem})
		return
	}
	p, err := h.o.Store.PendingSummary(ctx)
	if err != nil {
		h.o.Log.Error("health: cannot read queue", "error", err.Error())
		writeJSON(w, http.StatusServiceUnavailable, healthBody{Error: "database"})
		return
	}
	body := healthBody{OK: true, Pending: p.Count}
	if p.Count > 0 && p.OldestReceivedAt > 0 {
		if age := now.Unix() - p.OldestReceivedAt; age > 0 {
			body.OldestAge = age
		}
	}
	writeJSON(w, http.StatusOK, body)
}

// probe does one real write and one disk measurement. The result is kept
// briefly so that a burst of /health calls cannot occupy the writer.
func (h *Handler) probe(ctx context.Context, now time.Time) string {
	h.healthMu.Lock()
	defer h.healthMu.Unlock()
	if h.o.HealthCacheTTL > 0 && !h.healthChecked.IsZero() && time.Since(h.healthChecked) < h.o.HealthCacheTTL {
		return h.healthProblem
	}
	problem := ""
	if err := h.o.Store.ProbeWritable(ctx, now.Unix()); err != nil {
		problem = "database"
		h.o.Log.Error("health: database is not writable", "error", err.Error())
	} else if free, err := h.o.DiskFree(h.o.DataDir); err != nil {
		problem = "disk"
		h.o.Log.Error("health: cannot measure free disk space", "error", err.Error())
	} else if free < MinFreeBytes {
		problem = "disk"
		h.o.Log.Error("health: insufficient free disk space", "free_mb", free>>20, "minimum_mb", MinFreeBytes>>20)
	}
	h.healthChecked, h.healthProblem = time.Now(), problem
	return problem
}

type accepted struct {
	OK        bool   `json:"ok"`
	EventID   string `json:"event_id"`
	Duplicate bool   `json:"duplicate"`
}

// receive handles {method} /in/{source}[/sub/path][?query]; rest is the raw
// path behind "/in/".
func (h *Handler) receive(w http.ResponseWriter, r *http.Request, rest string) {
	started := time.Now()
	received := h.o.Now()
	name, sub := rest, ""
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		name, sub = rest[:i], rest[i:]
	}
	src, ok := h.o.Sources.ByName(name)
	if !ok || !src.Enabled {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	lg := h.o.Log.With("source", src.Name, "method", r.Method)

	if h.o.RequireSourceVerification && src.VerifyType == "" {
		writeError(w, http.StatusForbidden, "sender verification required")
		return
	}
	if !src.Allows(r.Method) {
		w.Header().Set("Allow", strings.Join(src.Methods, ", "))
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		lg.Info("webhook refused: method not allowed", "status", http.StatusMethodNotAllowed)
		return
	}
	if !ValidSubPath(sub) {
		writeError(w, http.StatusBadRequest, "invalid path")
		lg.Warn("webhook refused: invalid path", "status", http.StatusBadRequest)
		return
	}
	if r.ContentLength > h.o.MaxBodyBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "payload too large")
		return
	}
	// Wait with the body unread. The public listener also caps the number
	// of connections, so waiting requests cannot accumulate indefinitely.
	release, busyStatus := h.reserveReceive(r.Context(), src.ID)
	if busyStatus != 0 {
		if r.Context().Err() == nil {
			w.Header().Set("Retry-After", "5")
			writeError(w, busyStatus, "intake busy; retry later")
		}
		return
	}
	defer release()
	body, tooLarge, err := h.readBody(w, r)
	if tooLarge {
		writeError(w, http.StatusRequestEntityTooLarge, "payload too large")
		lg.Warn("webhook refused: body exceeds max_body_bytes", "status", http.StatusRequestEntityTooLarge)
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "unreadable body")
		lg.Info("webhook interrupted: incomplete request body", "status", http.StatusBadRequest)
		return
	}
	switch src.Verify(r.Header, body) {
	case source.VerifyFailed:
		writeError(w, http.StatusUnauthorized, "unauthorized")
		lg.Warn("webhook refused: verification failed", "status", http.StatusUnauthorized)
		return
	case source.VerifyUnavailable:
		writeError(w, http.StatusInternalServerError, "verification unavailable")
		lg.Error("webhook refused: source verification secret unavailable", "status", http.StatusInternalServerError)
		return
	}

	ev := &store.Event{
		Source:       src.Name,
		EventID:      eventID(r, src),
		ReceivedAt:   received.Unix(),
		ReceivedAtMs: received.UnixMilli(),
		Method:       r.Method,
		Path:         sub,
		Query:        r.URL.RawQuery,
		Headers:      storedHeaders(r, src),
		Body:         body,
	}
	if ip := h.clientIP(r); ip != "" {
		ev.Headers[forward.HeaderClientIP] = ip
	}
	ev.EventType = src.EventType(r.Header, body)
	lg = lg.With("event_id", ev.EventID, "bytes", len(body))

	if src.Mode == store.ModePassthrough {
		status := h.passthrough(w, r, src, ev)
		lg.Info("passthrough completed", "status", status, "duration_ms", time.Since(started).Milliseconds())
		return
	}

	// The row is committed and synced to disk before
	// the sender gets its answer. The insert is not tied to the client
	// connection: once we start storing we finish it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), storeTimeout)
	// One row per target that accepts this event type; each target has its
	// own queue. When no target wants it, the request is still acknowledged
	// and kept, marked as not forwarded.
	ackID := ev.EventID
	routes := src.Routes(ev.EventType)
	rows := make([]*store.Event, 0, len(routes))
	for _, route := range routes {
		row := ev
		if route.EndpointID != 0 {
			copyOf := *ev
			copyOf.EndpointID = route.EndpointID
			copyOf.EventID = ev.EventID + "#e" + strconv.FormatInt(route.EndpointID, 10)
			row = &copyOf
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		ev.Status, ev.LastError = store.StatusRejected, store.FilteredReason
		rows = append(rows, ev)
	} else if rows[0] != ev {
		ev = rows[0]
	}
	result, err := h.storeWithReserve(ctx, src.ID, rows)
	cancel()
	if errors.Is(err, store.ErrSourceCapacity) || errors.Is(err, store.ErrQueueCapacity) || errors.Is(err, store.ErrRouteChanged) {
		status := http.StatusServiceUnavailable
		if errors.Is(err, store.ErrSourceCapacity) {
			status = http.StatusTooManyRequests
		}
		w.Header().Set("Retry-After", "30")
		writeError(w, status, err.Error())
		return
	}
	if errors.Is(err, errDiskReserve) {
		w.Header().Set("Retry-After", "30")
		writeError(w, http.StatusServiceUnavailable, "storage reserve reached; retry later")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "storage failed")
		lg.Error("webhook could not be stored; the sender must retry",
			"status", http.StatusInternalServerError, "error", err.Error())
		return
	}
	if result == store.SourceGone {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	duplicate := result == store.Duplicate
	status := http.StatusOK
	if fixedStatus, contentType, fixedBody, ok := src.FixedResponse(); ok {
		status = fixedStatus
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", strconv.Itoa(len(fixedBody)))
		w.WriteHeader(status)
		io.WriteString(w, fixedBody)
	} else {
		writeJSON(w, status, accepted{OK: true, EventID: ackID, Duplicate: duplicate})
	}
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	lg.Info("webhook received", "status", status, "row_id", ev.ID, "duplicate", duplicate,
		"duration_ms", time.Since(started).Milliseconds())

	// Only after the answer: the sender never waits for the target.
	if !duplicate {
		h.o.Waker.Wake(src.ID)
		if h.o.Mirror != nil {
			h.o.Mirror.Enqueue(src, ev)
		}
	}
}

func (h *Handler) readBody(w http.ResponseWriter, r *http.Request) (body []byte, tooLarge bool, err error) {
	if r.ContentLength > h.o.MaxBodyBytes {
		return nil, true, nil
	}
	body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, h.o.MaxBodyBytes))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, true, nil
		}
		return nil, false, err
	}
	return body, false, nil
}

// passthrough forwards the request right away and hands back status,
// Content-Type and body. Nothing is stored.
func (h *Handler) passthrough(w http.ResponseWriter, r *http.Request, src *source.Source, ev *store.Event) int {
	if r.Method == http.MethodGet && h.o.Mirror != nil {
		h.o.Mirror.Enqueue(src, ev)
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.o.PassthroughTimeout)
	defer cancel()
	req, err := forward.NewRequest(ctx, forward.Params{
		Kind:       forward.Deliver,
		Target:     src.Target,
		AppendPath: true,
		Method:     ev.Method,
		Path:       ev.Path,
		Query:      ev.Query,
		Headers:    ev.Headers,
		Body:       ev.Body,
		Source:     src.Name,
		EventID:    ev.EventID,
		EventType:  ev.EventType,
		Attempt:    1,
		ReceivedAt: ev.ReceivedAt,
		Secret:     h.o.RelaySecret,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, "upstream unavailable")
		return http.StatusBadGateway
	}
	resp, err := h.o.Client.Do(req)
	if err != nil {
		writeError(w, http.StatusBadGateway, "upstream unavailable")
		return http.StatusBadGateway
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		// A nil entry stops net/http from guessing a type from the body.
		w.Header()["Content-Type"] = nil
	}
	if resp.ContentLength >= 0 {
		w.Header().Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
	return resp.StatusCode
}

// eventID is the sender's own ID when the source names a header for it,
// otherwise 16 random bytes as hex. A longer ID is shortened with a hash
// tail rather than cut off, so two long IDs can never collapse into one.
func eventID(r *http.Request, src *source.Source) string {
	if src.IDHeader != "" && !src.IsTokenHeader(src.IDHeader) {
		v := strings.ToValidUTF8(forward.CleanValue(r.Header.Get(src.IDHeader)), "")
		if len(v) > maxEventIDLength {
			sum := sha256.Sum256([]byte(v))
			v = forward.Truncate(v, maxEventIDLength-1-2*sha256.Size) + "~" + hex.EncodeToString(sum[:])
		}
		if v != "" {
			return v
		}
	}
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// storedHeaders keeps the original headers, lower-cased and unfiltered: the
// filter for outgoing requests lives in forward.NewRequest only. Two things
// never get stored: X-Relay-* headers of the sender (reserved for the relay)
// and, for a token source, the header whose value is the secret itself.
func storedHeaders(r *http.Request, src *source.Source) map[string]string {
	out := make(map[string]string, len(r.Header)+1)
	for name, values := range r.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-relay-") {
			continue
		}
		if src.IsTokenHeader(name) {
			continue
		}
		sep := ", "
		if lower == "cookie" {
			sep = "; "
		}
		value := strings.Join(values, sep)
		if lower == "cookie" {
			value = forward.WithoutAdminCookies(value)
			if value == "" {
				continue
			}
		}
		out[lower] = value
	}
	if r.Host != "" {
		out["host"] = r.Host
	}
	return out
}

// clientIP is the address the request really came from. A forwarded address
// is only believed when the connection itself comes from a trusted proxy;
// otherwise any sender could claim to be someone else.
func (h *Handler) clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return ""
	}
	peer = peer.Unmap()
	if !h.trusted(peer) {
		return peer.String()
	}
	for _, name := range []string{"Cf-Connecting-Ip", "True-Client-Ip", "X-Real-Ip"} {
		if ip, err := netip.ParseAddr(strings.TrimSpace(r.Header.Get(name))); err == nil {
			return ip.Unmap().String()
		}
	}
	// X-Forwarded-For: the rightmost address that is not a trusted proxy.
	parts := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(parts) - 1; i >= 0; i-- {
		if ip, err := netip.ParseAddr(strings.TrimSpace(parts[i])); err == nil && !h.trusted(ip.Unmap()) {
			return ip.Unmap().String()
		}
	}
	return peer.String()
}

func (h *Handler) trusted(ip netip.Addr) bool {
	for _, p := range h.o.TrustedProxies {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(status)
	w.Write(b)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
