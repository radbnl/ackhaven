// Package admin is the admin listener: login, sessions, CSRF and the
// screens. It shares nothing with the public listener. Sources change only
// through the register, events only through the store.
package admin

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"errors"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"

	"relay/internal/config"
	"relay/internal/deliver"
	"relay/internal/public"
	"relay/internal/source"
	"relay/internal/store"
)

//go:embed templates/*.html static/*
var assets embed.FS

const (
	sessionCookie = "relay_session"
	loginCookie   = "relay_login"
	sessionTTL    = 8 * time.Hour
	loginWindow   = 15 * time.Minute
	maxLogins     = 5
	maxFormBytes  = 1 << 20
)

// Deliverer is what the screens need from the deliverers.
type Deliverer interface {
	Wake(sourceID int64)
	WakeAll()
	LastAttempt(eventRowID int64) (deliver.Attempt, bool)
	Capacity() deliver.Capacity
}

// MirrorStats reports copies dropped from a full mirror queue.
type MirrorStats interface{ Dropped(sourceID int64) uint64 }

type Options struct {
	Cfg         *config.Config
	Store       *store.Store
	Sources     *source.Registry
	Deliver     Deliverer
	IntakeStats func() public.IntakeStats
	Mirror      MirrorStats // nil until mirroring exists
	Debug       DebugSender // nil: manual sending is off
	Now         func() time.Time
	Log         *slog.Logger
}

type Server struct {
	o         Options
	mux       *http.ServeMux
	pages     map[string]*template.Template
	dummyHash []byte

	mu sync.Mutex

	failures map[string][]time.Time
	blocked  map[string]time.Time
}

type session struct {
	id   string
	csrf string
	user store.User
}

// PagePaths lists the GET pages without parameters (used by the tests).
var PagePaths = []string{"/", "/sources", "/sources/new", "/events", "/queue", "/test", "/mirror", "/stats", "/audit", "/users", "/help"}

func New(o Options) (*Server, error) {
	if err := o.Store.BootstrapAdmin(context.Background(), o.Cfg.AdminPasswordHash); err != nil {
		return nil, err
	}
	s := &Server{
		o: o, mux: http.NewServeMux(), dummyHash: []byte(o.Cfg.AdminPasswordHash),
		failures: map[string][]time.Time{}, blocked: map[string]time.Time{},
		pages: map[string]*template.Template{},
	}
	for _, name := range []string{"login", "overview", "sources", "source_form", "confirm", "events", "event_group", "event", "queue", "test", "test_result", "mirror", "stats", "audit", "help", "users", "debug_result", "message"} {
		files := []string{"templates/layout.html", "templates/" + name + ".html"}
		if name == "events" || name == "event_group" {
			files = append(files, "templates/deliveries.html")
		}
		if name == "event" || name == "event_group" {
			files = append(files, "templates/request_preview.html")
		}
		if name == "stats" {
			files = append(files, "templates/performance.html")
		}
		if name == "overview" || name == "stats" {
			files = append(files, "templates/chart.html")
		}
		if name == "overview" || name == "stats" || name == "queue" {
			files = append(files, "templates/capacity.html")
		}
		t, err := template.New("").Funcs(funcs).ParseFS(assets, files...)
		if err != nil {
			return nil, err
		}
		s.pages[name] = t
	}
	s.routes()
	return s, nil
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /favicon.ico", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/x-icon")
		http.ServeFileFS(w, r, assets, "static/favicon.ico")
	})
	s.mux.HandleFunc("GET /static/{file}", s.static)
	s.mux.HandleFunc("GET /login", s.loginForm)
	s.mux.HandleFunc("POST /login", s.login)
	s.auth("POST /logout", s.logout)
	s.auth("GET /{$}", s.overview)
	s.auth("GET /sources", s.sourceList)
	s.auth("GET /sources/new", s.sourceNew)
	s.auth("POST /sources", s.sourceCreate)
	s.auth("GET /sources/{id}", s.sourceEdit)
	s.auth("POST /sources/{id}", s.sourceUpdate)
	s.auth("POST /sources/{id}/toggle", s.sourceToggle)
	s.auth("POST /sources/{id}/pause", s.sourcePause)
	s.auth("POST /sources/{id}/endpoints", s.endpointAdd)
	s.auth("POST /sources/{id}/endpoints/{eid}/toggle", s.endpointToggle)
	s.auth("POST /sources/{id}/endpoints/{eid}/delete", s.endpointDelete)
	s.auth("POST /sources/{id}/aliases", s.aliasAdd)
	s.auth("POST /sources/{id}/aliases/{aid}/delete", s.aliasDelete)
	s.auth("POST /sources/{id}/rename", s.sourceRename)
	s.auth("POST /sources/{id}/delete", s.sourceDelete)
	s.auth("GET /events", s.eventList)
	s.auth("GET /events/webhook/{id}", s.eventGroupDetail)
	s.auth("GET /events/{id}", s.eventDetail)
	s.auth("POST /events/{id}/replay", s.eventReplay)
	s.auth("POST /events/{id}/reject", s.eventReject)
	s.auth("POST /events/{id}/acknowledge", s.eventAcknowledge)
	if s.o.Debug != nil && s.o.Debug.Enabled() {
		s.auth("POST /events/{id}/send", s.eventSend)
	}
	s.auth("GET /queue", s.queue)
	s.auth("POST /queue/remove", s.queueRemoveSelected)
	s.auth("POST /queue/retry", s.queueRetry)
	s.auth("GET /test", s.testPage)
	s.auth("POST /test/{id}", s.testRun)
	s.auth("GET /mirror", s.mirrorPage)
	s.auth("GET /stats", s.statsPage)
	if s.o.Cfg.StatsAPIToken != "" {
		s.mux.HandleFunc("GET /api/stats", s.statsAPI)
	}
	s.auth("GET /audit", s.auditPage)
	s.auth("GET /help", func(w http.ResponseWriter, r *http.Request, sess *session) {
		s.render(w, http.StatusOK, "help", page{Title: "Help", Nav: "help", CSRF: sess.csrf})
	})
	s.auth("GET /users", s.usersPage)
	s.auth("POST /users", s.createUser)
	s.auth("POST /users/{id}/role", s.changeUserRole)
	s.auth("POST /users/{id}/password", s.resetUserPassword)
	s.auth("POST /users/{id}/status", s.changeUserStatus)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Content-Security-Policy", "default-src 'self'; base-uri 'none'; object-src 'none'; frame-ancestors 'none'; form-action 'self'")
	h.Set("X-Frame-Options", "DENY")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Cache-Control", "no-store")
	r.Body = http.MaxBytesReader(w, r.Body, maxFormBytes)
	s.mux.ServeHTTP(w, r)
}

// auth registers a route that needs a session; every POST also needs the
// CSRF token of that session.
func (s *Server) auth(pattern string, fn func(http.ResponseWriter, *http.Request, *session)) {
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		sess := s.session(r)
		if sess == nil {
			http.Redirect(w, r, "/login", http.StatusSeeOther)
			return
		}
		if sess.user.Role != store.RoleAdmin && pattern != "GET /{$}" && pattern != "GET /stats" && pattern != "POST /logout" {
			s.message(w, sess, http.StatusForbidden, "Your account cannot access this page.")
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), actorKey{}, sess.user.Username))
		if r.Method == http.MethodPost {
			if err := r.ParseForm(); err != nil {
				s.message(w, sess, http.StatusBadRequest, "The form could not be read.")
				return
			}
			if subtle.ConstantTimeCompare([]byte(r.PostFormValue("csrf")), []byte(sess.csrf)) != 1 {
				s.message(w, sess, http.StatusForbidden, "This form is invalid or has expired. Go back, refresh the page, and try again.")
				return
			}
		}
		fn(w, r, sess)
	})
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func randomToken() string {
	b := make([]byte, 32)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Server) session(r *http.Request) *session {
	c, err := r.Cookie(sessionCookie)
	if err != nil || c.Value == "" {
		return nil
	}
	user, csrf, err := s.o.Store.Session(r.Context(), hashToken(c.Value), s.o.Now().Unix())
	if err != nil {
		return nil
	}
	return &session{id: c.Value, csrf: csrf, user: user}
}

func secure(r *http.Request) bool {
	return r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

type actorKey struct{}

func (s *Server) audit(r *http.Request, action, sourceName, details string) store.Audit {
	if actor, ok := r.Context().Value(actorKey{}).(string); ok {
		if details != "" {
			details += "; "
		}
		details += "user=" + actor
	}
	return store.Audit{At: s.o.Now().Unix(), IP: clientIP(r), Action: action, Source: sourceName, Details: details}
}

func (s *Server) writeAudit(r *http.Request, action, sourceName, details string) {
	if err := s.o.Store.AddAudit(r.Context(), s.audit(r, action, sourceName, details)); err != nil {
		s.o.Log.Error("could not write audit entry", "action", action, "error", err.Error())
	}
}

func (s *Server) loginForm(w http.ResponseWriter, r *http.Request) {
	if s.session(r) != nil {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	s.renderLogin(w, r, http.StatusOK, "")
}

// renderLogin shows the form with a double-submit token: there is no session
// yet to hang a CSRF token on.
func (s *Server) renderLogin(w http.ResponseWriter, r *http.Request, status int, errMsg string) {
	token := ""
	if c, err := r.Cookie(loginCookie); err == nil && len(c.Value) == 64 {
		token = c.Value
	} else {
		token = randomToken()
		http.SetCookie(w, &http.Cookie{Name: loginCookie, Value: token, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: secure(r), MaxAge: 3600})
	}
	s.render(w, status, "login", page{Title: "Sign in", CSRF: token, Error: errMsg, Bare: true})
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		s.renderLogin(w, r, http.StatusBadRequest, "The form could not be read.")
		return
	}
	c, err := r.Cookie(loginCookie)
	if err != nil || len(c.Value) != 64 || subtle.ConstantTimeCompare([]byte(c.Value), []byte(r.PostFormValue("csrf"))) != 1 {
		s.render(w, http.StatusForbidden, "message", page{Title: "Access denied", Bare: true, Error: "This form is invalid or has expired. Open the sign-in page again."})
		return
	}
	ip, now := clientIP(r), s.o.Now()

	s.mu.Lock()
	recent := s.failures[ip][:0]
	for _, t := range s.failures[ip] {
		if now.Sub(t) < loginWindow {
			recent = append(recent, t)
		}
	}
	limited := len(recent) >= maxLogins
	if !limited {
		// Reserve the attempt before the slow bcrypt comparison, so parallel
		// requests cannot all slip past the limit; a correct password gives
		// the slot back.
		recent = append(recent, now)
	}
	s.failures[ip] = recent
	logBlock := false
	if limited {
		if last, ok := s.blocked[ip]; !ok || now.Sub(last) >= loginWindow {
			s.blocked[ip], logBlock = now, true
		}
	}
	s.mu.Unlock()

	if limited {
		if logBlock {
			s.writeAudit(r, "sign-in blocked", "", "too many failed attempts")
			s.o.Log.Warn("sign-in blocked after too many failed attempts", "ip", ip)
		}
		w.Header().Set("Retry-After", "900")
		s.renderLogin(w, r, http.StatusTooManyRequests, "Too many failed sign-in attempts. Try again in 15 minutes.")
		return
	}
	user, hash, err := s.o.Store.LoginUser(r.Context(), r.PostFormValue("username"))
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		s.fail(w, nil, err)
		return
	}
	// Compare a real hash even for unknown or disabled users.
	compare := []byte(hash)
	if err != nil {
		compare = s.dummyHash
	}
	if check := bcrypt.CompareHashAndPassword(compare, []byte(r.PostFormValue("password"))); check != nil || err != nil {
		s.writeAudit(r, "sign-in failed", "", "")
		s.o.Log.Warn("sign-in failed", "ip", ip)
		s.renderLogin(w, r, http.StatusUnauthorized, "Incorrect username or password.")
		return
	}
	s.mu.Lock()
	for i, t := range s.failures[ip] {
		if t.Equal(now) {
			s.failures[ip] = append(s.failures[ip][:i:i], s.failures[ip][i+1:]...)
			break
		}
	}
	s.mu.Unlock()

	sess := &session{id: randomToken(), csrf: randomToken(), user: user}
	if err := s.o.Store.SaveSession(r.Context(), hashToken(sess.id), sess.csrf, now.Add(sessionTTL).Unix(), now.Unix(), user); err != nil {
		s.fail(w, nil, err)
		return
	}
	r = r.WithContext(context.WithValue(r.Context(), actorKey{}, user.Username))
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: sess.id, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: secure(r), MaxAge: int(sessionTTL / time.Second)})
	http.SetCookie(w, &http.Cookie{Name: loginCookie, Value: "", Path: "/", MaxAge: -1})
	s.writeAudit(r, "sign-in successful", "", "")
	s.o.Log.Info("signed in to the admin interface", "ip", ip)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request, sess *session) {
	if err := s.o.Store.DeleteSession(r.Context(), hashToken(sess.id)); err != nil {
		s.fail(w, sess, err)
		return
	}
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: "", Path: "/", MaxAge: -1})
	s.writeAudit(r, "sign out", "", "")
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

func (s *Server) static(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("file")
	types := map[string]string{"app.css": "text/css; charset=utf-8", "app.js": "text/javascript; charset=utf-8"}
	ct, ok := types[name]
	if !ok {
		http.NotFound(w, r)
		return
	}
	b, err := assets.ReadFile("static/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", ct)
	w.Write(b)
}

// page is what every template gets.
type page struct {
	Version, BuildID string
	Viewer           bool
	Title            string
	Nav              string
	CSRF             string
	Flash            string
	Error            string
	Bare             bool // no navigation (login)
	Debug            bool
	Data             any
}

func (s *Server) render(w http.ResponseWriter, status int, name string, p page) {
	p.Debug = s.o.Debug != nil && s.o.Debug.Enabled()
	p.Version, p.BuildID = version, buildID
	s.renderTemplate(w, status, name, "layout", p)
}

func (s *Server) renderTemplate(w http.ResponseWriter, status int, name, templateName string, p page) {
	var buf bytes.Buffer
	if err := s.pages[name].ExecuteTemplate(&buf, templateName, p); err != nil {
		s.o.Log.Error("could not render page", "pagina", name, "error", err.Error())
		http.Error(w, "The page could not be rendered.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	buf.WriteTo(w)
}

func (s *Server) message(w http.ResponseWriter, sess *session, status int, msg string) {
	p := page{Title: "Notice", Error: msg}
	if sess != nil {
		p.CSRF = sess.csrf
		p.Viewer = sess.user.Role == store.RoleViewer
	} else {
		p.Bare = true
	}
	s.render(w, status, "message", p)
}

func (s *Server) fail(w http.ResponseWriter, sess *session, err error) {
	s.o.Log.Error("admin action failed", "error", err.Error())
	s.message(w, sess, http.StatusInternalServerError, "Could not read or write the database. Check the relay logs.")
}

var flashes = map[string]string{
	"created":     "Source added. Copy the webhook URL below to your sender.",
	"saved":       "Changes saved and applied.",
	"enabled":     "Source enabled.",
	"disabled":    "Source disabled. Senders receive HTTP 404 and deliveries stop.",
	"renamed":     "New URL generated. Update the sender now. The old URL no longer works.",
	"deleted":     "Source deleted.",
	"replayed":    "Event queued for delivery again.",
	"rejected":    "Event rejected. Delivery can continue with the next event.",
	"notpending":  "This event is no longer pending. No changes were made.",
	"retried":     "Pending events are being retried.",
	"paused":      "Delivery paused. Incoming webhooks are still accepted and stored.",
	"resumed":     "Delivery resumed for queued events.",
	"endpoint":    "Additional destination created. Matching new events will also be sent there.",
	"endpointoff": "Additional destination updated.",
	"endpointdel": "Additional destination removed.",
	"alias":       "Additional webhook URL created.",
	"aliasdel":    "Additional webhook URL removed. It now returns HTTP 404.",
}

func flash(r *http.Request) string { return flashes[r.URL.Query().Get("ok")] }

var funcs = template.FuncMap{
	"firstSendDelay": func(ev *store.Event) string {
		switch {
		case ev.Filtered():
			return "Not forwarded"
		case ev.ReceivedAtMs == 0:
			return "Not recorded"
		case ev.FirstSentAtMs == 0 && ev.Status == store.StatusPending:
			return "Awaiting first send"
		case ev.FirstSentAtMs < ev.ReceivedAtMs:
			return "Not recorded"
		default:
			return strconv.FormatInt(ev.FirstSentAtMs-ev.ReceivedAtMs, 10) + " ms"
		}
	},
	"decimal": func(value *float64) string {
		if value == nil {
			return "–"
		}
		return strconv.FormatFloat(*value, 'f', 1, 64)
	},
	"time": func(unix int64) string {
		if unix <= 0 {
			return "–"
		}
		return time.Unix(unix, 0).Format("2006-01-02 15:04:05")
	},
	"age": func(seconds int64) string { return deliver.Age(time.Duration(seconds) * time.Second) },
}
