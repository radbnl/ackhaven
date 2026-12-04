package admin

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"relay/internal/deliver"
	"relay/internal/source"
	"relay/internal/store"
)

const (
	pageSize     = 50
	previewBytes = 64 * 1024
	hexBytes     = 1024
)

func (s *Server) actor(r *http.Request) source.Actor { return source.Actor{IP: clientIP(r)} }

func (s *Server) webhookURL(name string) string { return s.o.Cfg.PublicBaseURL + "/in/" + name }

func pathID(r *http.Request) int64 {
	id, _ := strconv.ParseInt(r.PathValue("id"), 10, 64)
	return id
}

// confirmed reports whether a dangerous action was confirmed. Without
// JavaScript the first POST has no confirm field and gets a page asking for it.
func (s *Server) confirmed(w http.ResponseWriter, r *http.Request, sess *session, title, question, nav, back string) bool {
	if r.PostFormValue("confirm") == "1" {
		return true
	}
	s.render(w, http.StatusOK, "confirm", page{Title: title, Nav: nav, CSRF: sess.csrf,
		Data: map[string]any{"Question": question, "Action": r.URL.RequestURI(), "Back": back}})
	return false
}

// ---- overview ----

type overviewRow struct {
	Paused             bool
	Name, Mode         string
	ID                 int64
	Known, Enabled     bool
	Pending, Delivered int64
	Rejected           int64
	LastReceived       int64
	OldestAge          int64
	HasPending         bool
	MirrorUntil        int64
	VerificationIssue  string
}

func (s *Server) verificationIssue(src *source.Source) string {
	if s.o.Cfg.RequireSourceVerification && src.VerifyType == "" {
		return "Verification required"
	}
	if !src.SecretUsable() {
		return "Verification secret unavailable"
	}
	return ""
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request, sess *session) {
	ctx, now := r.Context(), s.o.Now()
	if r.URL.Query().Get("live") == "capacity" {
		capacity, err := s.queueCapacity(ctx, now.Unix(), "")
		if err != nil {
			s.fail(w, sess, err)
			return
		}
		s.renderTemplate(w, http.StatusOK, "overview", "capacity-values", page{Data: map[string]any{"Capacity": capacity}})
		return
	}
	stats, err := s.o.Store.Stats(ctx)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	rejectedToday, err := s.o.Store.RejectedSince(ctx, midnight.Unix())
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	var rows []overviewRow
	var stuck []string
	seen := map[string]bool{}
	fill := func(row *overviewRow) {
		if st := stats[row.Name]; st != nil {
			row.Pending, row.Delivered, row.Rejected, row.LastReceived = st.Pending, st.Delivered, st.Rejected, st.LastReceivedAt
			if st.OldestPendingAt > 0 {
				row.HasPending, row.OldestAge = true, max(now.Unix()-st.OldestPendingAt, 0)
			}
		}
	}
	for _, src := range s.o.Sources.All() {
		seen[src.Name] = true
		row := overviewRow{Name: src.Name, ID: src.ID, Mode: src.Mode, Known: true, Enabled: src.Enabled, VerificationIssue: s.verificationIssue(src)}
		if src.MirrorActive(now) {
			row.MirrorUntil = src.MirrorUntil
		}
		fill(&row)
		row.Paused = src.Paused
		if row.Enabled && !row.Paused && row.HasPending && row.OldestAge >= int64(s.o.Cfg.AlertAfterSeconds) {
			stuck = append(stuck, src.Name)
		}
		rows = append(rows, row)
	}
	var orphans []string
	for name := range stats {
		if !seen[name] {
			orphans = append(orphans, name)
		}
	}
	sort.Strings(orphans)
	for _, name := range orphans {
		row := overviewRow{Name: name}
		fill(&row)
		rows = append(rows, row)
	}
	var rejected int64
	for _, n := range rejectedToday {
		rejected += n
	}
	totals := s.tiles(ctx, now, rows)
	since := now.Truncate(time.Hour).Add(-23 * time.Hour)
	hours, err := s.o.Store.HourlyStats(ctx, since.Unix())
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	buckets := hourlyBuckets(hours, since, now)
	const period = "Last 24 hours · by receipt hour"
	capacity, err := s.queueCapacity(ctx, now.Unix(), "")
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	viewer := sess.user.Role == store.RoleViewer
	if viewer {
		rows = nil
		stuck = nil
	}
	s.render(w, http.StatusOK, "overview", page{Viewer: viewer, Title: "Overview", Nav: "overview", CSRF: sess.csrf, Flash: flash(r),
		Data: map[string]any{"Rows": rows, "Tiles": totals, "Stuck": stuck, "RejectedToday": rejected, "AlertAfter": int64(s.o.Cfg.AlertAfterSeconds),
			"Capacity": capacity, "Volume": activityPlot(volumeMetric, period, buckets), "Delay": activityPlot(delayMetric, period, buckets)}})
}

// ---- sources ----

type sourceRow struct {
	*source.Source
	URL               string
	Pending           int64
	Stats             store.SourceStats
	OldestAge         int64
	Stuck             bool
	MirrorActive      bool
	VerificationIssue string
}

func (s *Server) sourceList(w http.ResponseWriter, r *http.Request, sess *session) {
	stats, err := s.o.Store.Stats(r.Context())
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	var rows []sourceRow
	now, find := s.o.Now(), strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	for _, src := range s.o.Sources.All() {
		if find != "" && !strings.Contains(strings.ToLower(src.Name+" "+src.Target), find) {
			continue
		}
		row := sourceRow{Source: src, URL: s.webhookURL(src.Name), MirrorActive: src.MirrorActive(now), VerificationIssue: s.verificationIssue(src)}
		if st := stats[src.Name]; st != nil {
			row.Pending, row.Stats = st.Pending, *st
			if st.OldestPendingAt > 0 {
				row.OldestAge = max(now.Unix()-st.OldestPendingAt, 0)
				row.Stuck = src.Enabled && !src.Paused && row.OldestAge >= int64(s.o.Cfg.AlertAfterSeconds)
			}
		}
		rows = append(rows, row)
	}
	p := page{Title: "Sources", Nav: "sources", CSRF: sess.csrf, Flash: flash(r), Data: map[string]any{"Rows": rows, "NoBase": s.o.Cfg.PublicBaseURL == "", "Q": r.URL.Query().Get("q"), "Total": len(s.o.Sources.All())}}
	if r.URL.Query().Get("err") == "pending" {
		p.Error = "This source has pending events. Deliver or reject them before deleting the source."
	}
	s.render(w, http.StatusOK, "sources", p)
}

type sourceForm struct {
	Endpoints           []store.Endpoint
	Aliases             []aliasRow
	SubErrors           source.FieldErrors
	Curl                string
	Paused              bool
	IsNew               bool
	ID                  int64
	Name, URL           string
	ShortName           string
	In                  source.Input
	Methods             map[string]bool
	KnownMethods        []string
	Errors              source.FieldErrors
	HasSecret           bool
	SecretBroken        bool
	MirrorActive        bool
	RequireVerification bool
	NoMirrorKey         bool
	NoBase              bool
	Enabled             bool
}

func (s *Server) newForm(in source.Input) sourceForm {
	f := sourceForm{In: in, RequireVerification: s.o.Cfg.RequireSourceVerification, Methods: map[string]bool{}, KnownMethods: source.KnownMethods, Errors: source.FieldErrors{},
		NoMirrorKey: s.o.Cfg.MirrorSecret == "", NoBase: s.o.Cfg.PublicBaseURL == ""}
	for _, m := range in.Methods {
		f.Methods[strings.ToUpper(m)] = true
	}
	return f
}

func formInput(r *http.Request) source.Input {
	v := func(k string) string { return strings.TrimSpace(r.PostFormValue(k)) }
	return source.Input{
		Target: v("target"), Mode: v("mode"), Methods: r.PostForm["methods"], IDHeader: v("id_header"),
		ResponseStatus: v("response_status"), ResponseBody: strings.ReplaceAll(r.PostFormValue("response_body"), "\r\n", "\n"),
		ResponseContentType: v("response_content_type"),
		VerifyType:          v("verify_type"), VerifyHeader: v("verify_header"), VerifySecret: r.PostFormValue("verify_secret"),
		VerifyEncoding: v("verify_encoding"), VerifyPrefix: r.PostFormValue("verify_prefix"),
		MirrorTarget: v("mirror_target"), MirrorUntil: v("mirror_until"), MirrorTimeout: v("mirror_timeout"),
		EventField: v("event_field"), EventFilter: v("event_filter"), Concurrency: v("concurrency"),
		Enabled: r.PostFormValue("enabled") != "",
	}
}

func (s *Server) sourceNew(w http.ResponseWriter, r *http.Request, sess *session) {
	f := s.newForm(source.Input{Mode: store.ModeQueue, Methods: source.DefaultMethods, MirrorTimeout: "5", Concurrency: "1", Enabled: true})
	f.IsNew, f.Enabled = true, true
	s.render(w, http.StatusOK, "source_form", page{Title: "Add source", Nav: "sources", CSRF: sess.csrf, Data: f})
}

func (s *Server) sourceCreate(w http.ResponseWriter, r *http.Request, sess *session) {
	in := formInput(r)
	short := strings.TrimSpace(r.PostFormValue("short_name"))
	name, nameErr := source.NewName(short)
	in.Name = name
	var fe source.FieldErrors
	var src *source.Source
	var err error
	if nameErr == nil {
		src, fe, err = s.o.Sources.Create(r.Context(), in, s.actor(r))
		if err != nil {
			s.fail(w, sess, err)
			return
		}
	} else {
		in.Name = "x" // only to collect the other field errors
		fe = source.Check(in, s.o.Now())
		fe["short_name"] = nameErr.Error()
	}
	if len(fe) > 0 {
		in.VerifySecret = ""
		f := s.newForm(in)
		f.IsNew, f.ShortName, f.Errors, f.Enabled = true, short, fe, in.Enabled
		s.render(w, http.StatusUnprocessableEntity, "source_form", page{Title: "Add source", Nav: "sources", CSRF: sess.csrf,
			Error: "Source could not be saved. Check the highlighted fields.", Data: f})
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/sources/%d?ok=created", src.ID), http.StatusSeeOther)
}

func (s *Server) editForm(src *source.Source, in source.Input, fe source.FieldErrors) sourceForm {
	f := s.newForm(in)
	f.ID, f.Name, f.URL, f.Enabled = src.ID, src.Name, s.webhookURL(src.Name), in.Enabled
	f.HasSecret, f.SecretBroken = src.VerifySecretEnc != "", !src.SecretUsable()
	f.MirrorActive, f.Paused = src.MirrorActive(s.o.Now()), src.Paused
	f.Curl = curlExample(src, f.URL)
	f.Endpoints = src.Endpoints
	for _, al := range src.Aliases {
		f.Aliases = append(f.Aliases, aliasRow{ID: al.ID, URL: s.webhookURL(al.Name)})
	}
	if fe != nil {
		f.Errors = fe
	}
	return f
}

func inputOf(src *source.Source) source.Input {
	in := source.Input{
		Target: src.Target, Mode: src.Mode, Methods: src.Methods, IDHeader: src.IDHeader,
		ResponseBody: src.ResponseBody, ResponseContentType: src.ResponseContentType,
		VerifyType: src.VerifyType, VerifyHeader: src.VerifyHeader, VerifyEncoding: src.VerifyEncoding, VerifyPrefix: src.VerifyPrefix,
		MirrorTarget: src.MirrorTarget, Enabled: src.Enabled, EventField: src.EventField, EventFilter: src.EventFilter, Concurrency: strconv.Itoa(max(src.Concurrency, 1)),
	}
	if src.ResponseStatus != 0 {
		in.ResponseStatus = strconv.Itoa(src.ResponseStatus)
	}
	if src.MirrorUntil > 0 {
		in.MirrorUntil = time.Unix(src.MirrorUntil, 0).Format("2006-01-02T15:04")
	}
	if src.MirrorTimeout%time.Second == 0 {
		in.MirrorTimeout = strconv.Itoa(int(src.MirrorTimeout / time.Second))
	} else {
		in.MirrorTimeout = src.MirrorTimeout.String()
	}
	return in
}

func (s *Server) sourceEdit(w http.ResponseWriter, r *http.Request, sess *session) {
	src, ok := s.o.Sources.ByID(pathID(r))
	if !ok {
		s.message(w, sess, http.StatusNotFound, "This source no longer exists.")
		return
	}
	s.render(w, http.StatusOK, "source_form", page{Title: "Source " + src.Name, Nav: "sources", CSRF: sess.csrf, Flash: flash(r),
		Data: s.editForm(src, inputOf(src), nil)})
}

func (s *Server) sourceUpdate(w http.ResponseWriter, r *http.Request, sess *session) {
	src, ok := s.o.Sources.ByID(pathID(r))
	if !ok {
		s.message(w, sess, http.StatusNotFound, "This source no longer exists.")
		return
	}
	in := formInput(r)
	fe, err := s.o.Sources.Update(r.Context(), src.ID, in, s.actor(r))
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	if len(fe) > 0 {
		in.VerifySecret = ""
		s.render(w, http.StatusUnprocessableEntity, "source_form", page{Title: "Source " + src.Name, Nav: "sources", CSRF: sess.csrf,
			Error: "Changes could not be saved. Check the highlighted fields.", Data: s.editForm(src, in, fe)})
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/sources/%d?ok=saved", src.ID), http.StatusSeeOther)
}

func (s *Server) sourceToggle(w http.ResponseWriter, r *http.Request, sess *session) {
	src, ok := s.o.Sources.ByID(pathID(r))
	if !ok {
		s.message(w, sess, http.StatusNotFound, "This source no longer exists.")
		return
	}
	if err := s.o.Sources.SetEnabled(r.Context(), src.ID, !src.Enabled, s.actor(r)); err != nil {
		s.fail(w, sess, err)
		return
	}
	ok2 := "enabled"
	if src.Enabled {
		ok2 = "disabled"
	}
	http.Redirect(w, r, "/sources?ok="+ok2, http.StatusSeeOther)
}

func (s *Server) sourcePause(w http.ResponseWriter, r *http.Request, sess *session) {
	src, ok := s.o.Sources.ByID(pathID(r))
	if !ok {
		s.message(w, sess, http.StatusNotFound, "This source no longer exists.")
		return
	}
	if err := s.o.Sources.SetPaused(r.Context(), src.ID, !src.Paused, s.actor(r)); err != nil {
		s.fail(w, sess, err)
		return
	}
	result := "paused"
	if src.Paused {
		result = "resumed"
		s.o.Deliver.Wake(src.ID)
	}
	http.Redirect(w, r, fmt.Sprintf("/sources/%d?ok=%s", src.ID, result), http.StatusSeeOther)
}

func (s *Server) sourceRename(w http.ResponseWriter, r *http.Request, sess *session) {
	src, ok := s.o.Sources.ByID(pathID(r))
	if !ok {
		s.message(w, sess, http.StatusNotFound, "This source no longer exists.")
		return
	}
	if !s.confirmed(w, r, sess, "Generate new URL", "Generate a new URL for "+src.Name+"? The old URL will immediately return HTTP 404. Update the sender to use the new URL. Existing events stay with the source.", "sources", "/sources") {
		return
	}
	if _, err := s.o.Sources.Rename(r.Context(), src.ID, s.actor(r)); err != nil {
		s.fail(w, sess, err)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/sources/%d?ok=renamed", src.ID), http.StatusSeeOther)
}

func (s *Server) sourceDelete(w http.ResponseWriter, r *http.Request, sess *session) {
	src, ok := s.o.Sources.ByID(pathID(r))
	if !ok {
		s.message(w, sess, http.StatusNotFound, "This source no longer exists.")
		return
	}
	if !s.confirmed(w, r, sess, "Delete source", "Delete source "+src.Name+"? Its webhook URL will return HTTP 404. Delivered and rejected events will remain until their retention period expires.", "sources", "/sources") {
		return
	}
	err := s.o.Sources.Delete(r.Context(), src.ID, s.actor(r))
	switch {
	case errors.Is(err, store.ErrHasPending):
		http.Redirect(w, r, "/sources?err=pending", http.StatusSeeOther)
	case err != nil:
		s.fail(w, sess, err)
	default:
		http.Redirect(w, r, "/sources?ok=deleted", http.StatusSeeOther)
	}
}

// ---- events ----

func parseDay(v string, addDay bool) int64 {
	t, err := time.ParseInLocation("2006-01-02", strings.TrimSpace(v), time.Local)
	if err != nil {
		return 0
	}
	if addDay {
		t = t.AddDate(0, 0, 1)
	}
	return t.Unix()
}

func (s *Server) sourceNames(ctx context.Context) []string {
	set := map[string]bool{}
	for _, src := range s.o.Sources.All() {
		set[src.Name] = true
	}
	if names, err := s.o.Store.EventSources(ctx); err == nil {
		for _, n := range names {
			set[n] = true
		}
	}
	out := make([]string, 0, len(set))
	for n := range set {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

type webhookView struct {
	*store.EventGroup
	Targets map[int64]string
}

func (s *Server) eventList(w http.ResponseWriter, r *http.Request, sess *session) {
	q := r.URL.Query()
	pageNo, _ := strconv.Atoi(q.Get("page"))
	if pageNo < 1 {
		pageNo = 1
	}
	status := q.Get("status")
	if status != store.StatusPending && status != store.StatusDelivered && status != store.StatusRejected {
		status = ""
	}
	f := store.EventFilter{Source: q.Get("source"), Status: status, From: parseDay(q.Get("from"), false), To: parseDay(q.Get("to"), true),
		Type:   strings.TrimSpace(q.Get("type")),
		Search: strings.TrimSpace(q.Get("q")), InBody: q.Get("body") != "",
		Limit: pageSize + 1, Offset: (pageNo - 1) * pageSize}
	result, err := s.o.Store.ListEventGroups(r.Context(), f)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	events := result.Groups
	more := len(events) > pageSize
	if more {
		events = events[:pageSize]
	}
	link := func(p int) string {
		v := url.Values{}
		for _, k := range []string{"source", "status", "type", "from", "to", "q", "body"} {
			if q.Get(k) != "" {
				v.Set(k, q.Get(k))
			}
		}
		v.Set("page", strconv.Itoa(p))
		return "/events?" + v.Encode()
	}
	targets := s.eventDestinations()
	webhooks := make([]webhookView, len(events))
	for i := range events {
		webhooks[i] = webhookView{&events[i], targets[events[i].First.Source]}
	}
	data := map[string]any{"Totals": result.Totals, "Events": webhooks, "Sources": s.sourceNames(r.Context()), "Source": f.Source, "Status": status,
		"From": q.Get("from"), "To": q.Get("to"), "Page": pageNo, "Q": f.Search, "InBody": f.InBody, "Type": f.Type, "ListQuery": q.Encode()}
	if pageNo > 1 {
		data["Prev"] = link(pageNo - 1)
	}
	if more {
		data["Next"] = link(pageNo + 1)
	}
	s.render(w, http.StatusOK, "events", page{Title: "Events", Nav: "events", CSRF: sess.csrf, Data: data})
}

func (s *Server) eventGroupDetail(w http.ResponseWriter, r *http.Request, sess *session) {
	group, err := s.o.Store.EventGroup(r.Context(), pathID(r), previewBytes)
	if errors.Is(err, store.ErrNotFound) {
		s.message(w, sess, http.StatusNotFound, "This webhook no longer exists.")
		return
	}
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	data := struct {
		webhookView
		Request requestPreview
	}{webhookView{group, s.eventDestinations()[group.First.Source]}, previewRequest(group.First)}
	s.render(w, http.StatusOK, "event_group", page{Title: fmt.Sprintf("Webhook #%d", group.ID), Nav: "events", CSRF: sess.csrf, Data: data})
}

type headerRow struct{ Name, Value string }

// preview shows at most the first 64 KB of a body as text. Invalid UTF-8 is
// shown as a hex dump of the first bytes instead. Either way the result is
// plain text for a <pre>; html/template escapes it.
func preview(body []byte, full int64) (text string, isHex bool) {
	b := body
	if int64(len(b)) < full {
		// The cut may have landed inside a multi-byte character.
		for i := 0; i < utf8.UTFMax && len(b) > 0 && !utf8.Valid(b); i++ {
			b = b[:len(b)-1]
		}
	}
	if utf8.Valid(b) {
		return string(b), false
	}
	if len(body) > hexBytes {
		body = body[:hexBytes]
	}
	return hex.Dump(body), true
}

type requestPreview struct {
	Headers            []headerRow
	Body               string
	BodySize           int64
	BodyHex, Truncated bool
}

func previewRequest(ev *store.Event) requestPreview {
	var headers []headerRow
	for k, v := range ev.Headers {
		headers = append(headers, headerRow{k, v})
	}
	sort.Slice(headers, func(i, j int) bool { return headers[i].Name < headers[j].Name })
	text, isHex := preview(ev.Body, ev.BodySize)
	if !isHex && ev.BodySize == int64(len(ev.Body)) {
		// Indent JSON for reading. It stays plain text in a <pre>.
		var pretty bytes.Buffer
		if json.Indent(&pretty, ev.Body, "", "  ") == nil {
			text = pretty.String()
		}
	}
	return requestPreview{Headers: headers, Body: text, BodySize: ev.BodySize, BodyHex: isHex, Truncated: ev.BodySize > int64(len(ev.Body))}
}

func (s *Server) eventDetail(w http.ResponseWriter, r *http.Request, sess *session) {
	s.showEvent(w, r, sess, http.StatusOK, "", nil)
}

func (s *Server) showEvent(w http.ResponseWriter, r *http.Request, sess *session, status int, errMsg string, extra map[string]any) {
	ctx := r.Context()
	ev, err := s.o.Store.Event(ctx, pathID(r), previewBytes)
	if errors.Is(err, store.ErrNotFound) {
		s.message(w, sess, http.StatusNotFound, "This event no longer exists.")
		return
	}
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	mirror, _ := s.o.Store.MirrorLogFor(ctx, ev.Source, ev.EventID)
	debug, _ := s.o.Store.ListDebugLog(ctx, ev.ID)
	src, known := s.o.Sources.ByName(ev.Source)
	data := map[string]any{
		"Event": ev, "Request": previewRequest(ev),
		"Mirror": mirror, "DebugLog": debug, "Known": known, "Pending": ev.Status == store.StatusPending,
		"Methods": source.DefaultMethods, "Destination": replayDestination(src, ev), "ClientIP": ev.Headers["x-relay-client-ip"], "Now": s.o.Now().Unix(),
		"ContentType": ev.Headers["content-type"], "SingleAttempt": ev.Headers[store.HeaderSingleAttempt] != "",
		"Scheme": "https", "Host": "", "PathQuery": "", "WithPath": false, "NoHeaders": false, "KeepSecrets": false,
		"FormOpen": false, "Result": nil,
	}
	if s.o.Debug != nil && s.o.Debug.Enabled() {
		data["Hosts"] = s.o.Debug.Hosts()
	}
	for k, v := range extra {
		data[k] = v
	}
	title := fmt.Sprintf("Delivery #%d", ev.ID)
	if ev.Filtered() {
		title = fmt.Sprintf("Filtered event #%d", ev.ID)
	}
	s.render(w, status, "event", page{Title: title, Nav: "events", CSRF: sess.csrf, Flash: flash(r), Error: errMsg, Data: data})
}

func replayDestination(src *source.Source, ev *store.Event) string {
	if src == nil || src.Name != ev.Source {
		return ""
	}
	if ev.EndpointID == 0 {
		return src.Target
	}
	if ep, ok := src.Endpoint(ev.EndpointID); ok {
		return fmt.Sprintf("%s (%s)", ep.Name, ep.Target)
	}
	return ""
}

func (s *Server) eventReplay(w http.ResponseWriter, r *http.Request, sess *session) {
	id := pathID(r)
	ev, err := s.o.Store.Event(r.Context(), id, 0)
	if errors.Is(err, store.ErrNotFound) {
		s.message(w, sess, http.StatusNotFound, "This event no longer exists.")
		return
	}
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	if ev.Filtered() {
		s.message(w, sess, http.StatusConflict, "This event has no matching destination and cannot be replayed.")
		return
	}
	src, _ := s.o.Sources.ByName(ev.Source)
	dest := replayDestination(src, ev)
	if dest == "" {
		s.message(w, sess, http.StatusConflict, "This event's source or destination no longer exists.")
		return
	}
	question := fmt.Sprintf("Replay event %s to %s? Its current status is %s. The receiver may perform the original action again.", ev.EventID, dest, ev.Status)
	if !s.confirmed(w, r, sess, "Replay event", question, "events", fmt.Sprintf("/events/%d", id)) {
		return
	}
	n, err := s.o.Store.Replay(r.Context(), store.ReplayFilter{ID: id}, s.o.Now().Unix(),
		s.audit(r, "replay", ev.Source, fmt.Sprintf("event %d", id)))
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	if n == 0 {
		s.message(w, sess, http.StatusConflict, "This event is no longer available for replay. Check its source and destination.")
		return
	}
	s.o.Deliver.Wake(src.ID)
	http.Redirect(w, r, fmt.Sprintf("/events/%d?ok=replayed", id), http.StatusSeeOther)
}

func (s *Server) eventReject(w http.ResponseWriter, r *http.Request, sess *session) {
	id := pathID(r)
	ev, err := s.o.Store.Event(r.Context(), id, 0)
	if errors.Is(err, store.ErrNotFound) {
		s.message(w, sess, http.StatusNotFound, "This event no longer exists.")
		return
	}
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	back := url.URL{Path: fmt.Sprintf("/events/%d", id)}
	params := url.Values{}
	if r.URL.Query().Get("from") == "queue" {
		back.Path = "/queue"
		if name := r.URL.Query().Get("source"); name != "" {
			params.Set("source", name)
			back.RawQuery = params.Encode()
		}
		if ev.Status == store.StatusPending {
			src, _ := s.o.Sources.ByName(ev.Source)
			target := replayDestination(src, ev)
			question := fmt.Sprintf("Remove delivery #%d from the queue for %s?", id, ev.Source)
			if target != "" {
				question += " Destination: " + target + "."
			}
			question += " This stops future retries. A request already in progress can still finish."
			if !s.confirmed(w, r, sess, "Remove from queue", question, "queue", back.String()) {
				return
			}
		}
	}
	ok, err := s.o.Store.RejectPending(r.Context(), id, "manually rejected (admin interface)",
		s.audit(r, "event rejected", ev.Source, fmt.Sprintf("event %d", id)))
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	params.Set("ok", "notpending")
	if ok {
		params.Set("ok", "rejected")
		if src, found := s.o.Sources.ByName(ev.Source); found {
			s.o.Deliver.Wake(src.ID)
		}
	}
	back.RawQuery = params.Encode()
	http.Redirect(w, r, back.String(), http.StatusSeeOther)
}

// ---- queue ----

func (s *Server) queue(w http.ResponseWriter, r *http.Request, sess *session) {
	name := r.URL.Query().Get("source")
	events, err := s.o.Store.ListPending(r.Context(), name, queuePageSize)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	now := s.o.Now().Unix()
	capacity, err := s.queueCapacity(r.Context(), now, name)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	counts := capacity.Counts
	count := counts[name]
	if name == "" {
		for _, n := range counts {
			count += n
		}
	} else if count == 0 {
		// Keep an emptied queue selected, including after a successful retry.
		counts[name] = 0
	}
	p := page{Title: "Queue", Nav: "queue", CSRF: sess.csrf, Flash: flash(r),
		Data: map[string]any{"Events": events, "Counts": counts, "Source": name, "Count": count, "Now": now, "Capacity": capacity, "Full": count > queuePageSize, "Targets": s.eventDestinations()}}
	if r.URL.Query().Get("live") == "queue" {
		s.renderTemplate(w, http.StatusOK, "queue", "queue-update", p)
		return
	}
	if n, err := strconv.Atoi(r.URL.Query().Get("removed")); err == nil && n >= 0 && n <= queuePageSize {
		p.Flash = fmt.Sprintf("Pending deliveries removed: %d.", n)
	}
	s.render(w, http.StatusOK, "queue", p)
}

func (s *Server) queueRetry(w http.ResponseWriter, r *http.Request, sess *session) {
	name := r.PostFormValue("source")
	details := "all sources; {n} events"
	if name != "" {
		details = "{n} events"
	}
	if _, err := s.o.Store.RetryNow(r.Context(), name, s.o.Now().Unix(), s.audit(r, "retry now", name, details)); err != nil {
		s.fail(w, sess, err)
		return
	}
	s.o.Deliver.WakeAll()
	redirect := "/queue?ok=retried"
	if name != "" {
		redirect += "&source=" + url.QueryEscape(name)
	}
	http.Redirect(w, r, redirect, http.StatusSeeOther)
}

// ---- test ----

func (s *Server) testPage(w http.ResponseWriter, r *http.Request, sess *session) {
	s.render(w, http.StatusOK, "test", page{Title: "Test", Nav: "test", CSRF: sess.csrf, Data: s.o.Sources.All()})
}

// testRun queues a test event and waits briefly for the result of its single
// delivery attempt.
func (s *Server) testRun(w http.ResponseWriter, r *http.Request, sess *session) {
	src, ok := s.o.Sources.ByID(pathID(r))
	if !ok || !src.Enabled {
		s.message(w, sess, http.StatusNotFound, "This source no longer exists or is disabled.")
		return
	}
	ctx := r.Context()
	received := s.o.Now()
	ev := &store.Event{
		Source: src.Name, EventID: "test-" + randomToken()[:16], ReceivedAt: received.Unix(), ReceivedAtMs: received.UnixMilli(), Method: http.MethodPost,
		Headers: map[string]string{"content-type": "application/json", store.HeaderSingleAttempt: "1"},
		Body:    []byte(`{"relay_test": true}`),
	}
	res, err := s.o.Store.InsertEvent(ctx, src.ID, ev)
	if err != nil || res != store.Inserted {
		if err == nil {
			err = errors.New("test event could not be queued")
		}
		s.fail(w, sess, err)
		return
	}
	s.writeAudit(r, "test-event", src.Name, fmt.Sprintf("event %d", ev.ID))
	s.o.Deliver.Wake(src.ID)

	deadline := time.Now().Add(s.o.Cfg.DeliverTimeout + 5*time.Second)
	cur := ev
	for time.Now().Before(deadline) {
		if got, err := s.o.Store.Event(ctx, ev.ID, 0); err == nil {
			cur = got
			if cur.Status != store.StatusPending {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
	data := map[string]any{"Source": src.Name, "Event": cur, "Waiting": cur.Status == store.StatusPending}
	if a, ok := s.o.Deliver.LastAttempt(ev.ID); ok {
		data["Attempt"], data["DurationMs"] = a, a.Duration.Milliseconds()
	}
	if cur.Status == store.StatusPending {
		data["Ahead"], _ = s.o.Store.PendingAhead(ctx, src.Name, ev.ID)
	}
	s.render(w, http.StatusOK, "test_result", page{Title: "Test result", Nav: "test", CSRF: sess.csrf, Data: data})
}

// ---- mirror and audit ----

type mirrorRow struct {
	Source     string
	OK, Failed int64
	Dropped    uint64
}

func (s *Server) mirrorPage(w http.ResponseWriter, r *http.Request, sess *session) {
	ctx := r.Context()
	entries, err := s.o.Store.ListMirrorLog(ctx, 200)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	counts, err := s.o.Store.MirrorCounts(ctx)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	var rows []mirrorRow
	seen := map[string]bool{}
	for _, src := range s.o.Sources.All() {
		c := counts[src.Name]
		row := mirrorRow{Source: src.Name, OK: c.OK, Failed: c.Failed}
		if s.o.Mirror != nil {
			row.Dropped = s.o.Mirror.Dropped(src.ID)
		}
		seen[src.Name] = true
		if src.MirrorTarget != "" || c.OK+c.Failed > 0 || row.Dropped > 0 {
			rows = append(rows, row)
		}
	}
	for name, c := range counts {
		if !seen[name] {
			rows = append(rows, mirrorRow{Source: name, OK: c.OK, Failed: c.Failed})
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Source < rows[j].Source })
	s.render(w, http.StatusOK, "mirror", page{Title: "Mirroring", Nav: "mirror", CSRF: sess.csrf, Data: map[string]any{"Rows": rows, "Entries": entries}})
}

func (s *Server) auditPage(w http.ResponseWriter, r *http.Request, sess *session) {
	entries, err := s.o.Store.ListAudit(r.Context(), 200)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	s.render(w, http.StatusOK, "audit", page{Title: "Audit log", Nav: "audit", CSRF: sess.csrf, Data: entries})
}

var _ = deliver.OutcomeDelivered

type aliasRow struct {
	ID  int64
	URL string
}

// targetNames maps an endpoint id to its name, for showing where an event goes.
func (s *Server) eventDestinations() map[string]map[int64]string {
	out := map[string]map[int64]string{}
	for _, src := range s.o.Sources.All() {
		destinations := map[int64]string{0: "Primary destination (" + src.Target + ")"}
		for _, e := range src.Endpoints {
			destinations[e.ID] = fmt.Sprintf("%s (%s)", e.Name, e.Target)
		}
		out[src.Name] = destinations
	}
	return out
}

func subID(r *http.Request, name string) int64 {
	id, _ := strconv.ParseInt(r.PathValue(name), 10, 64)
	return id
}

// subResult finishes an action on an extra target or URL: back to the
// source page, or the page again with the field errors.
func (s *Server) subResult(w http.ResponseWriter, r *http.Request, sess *session, ok string, fe source.FieldErrors, err error) {
	id := pathID(r)
	var fieldErrs source.FieldErrors
	switch {
	case errors.As(err, &fieldErrs):
		fe = fieldErrs
	case errors.Is(err, store.ErrHasPending):
		fe = source.FieldErrors{"endpoint": "cannot remove this destination while it has pending events"}
	case errors.Is(err, store.ErrNotFound):
		s.message(w, sess, http.StatusNotFound, "This source or item no longer exists.")
		return
	case err != nil:
		s.fail(w, sess, err)
		return
	}
	if len(fe) > 0 {
		src, found := s.o.Sources.ByID(id)
		if !found {
			s.message(w, sess, http.StatusNotFound, "This source no longer exists.")
			return
		}
		f := s.editForm(src, inputOf(src), nil)
		f.SubErrors = fe
		s.render(w, http.StatusUnprocessableEntity, "source_form", page{Title: "Source " + src.Name, Nav: "sources", CSRF: sess.csrf,
			Error: "Not saved: " + fe.Error() + ".", Data: f})
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/sources/%d?ok=%s", id, ok), http.StatusSeeOther)
}

func (s *Server) endpointAdd(w http.ResponseWriter, r *http.Request, sess *session) {
	fe, err := s.o.Sources.AddEndpoint(r.Context(), pathID(r), r.PostFormValue("endpoint_name"), r.PostFormValue("endpoint_target"),
		r.PostFormValue("endpoint_filter"), s.actor(r))
	s.subResult(w, r, sess, "endpoint", fe, err)
}

func (s *Server) endpointToggle(w http.ResponseWriter, r *http.Request, sess *session) {
	s.subResult(w, r, sess, "endpointoff", nil, s.o.Sources.ToggleEndpoint(r.Context(), pathID(r), subID(r, "eid"), s.actor(r)))
}

func (s *Server) endpointDelete(w http.ResponseWriter, r *http.Request, sess *session) {
	s.subResult(w, r, sess, "endpointdel", nil, s.o.Sources.RemoveEndpoint(r.Context(), pathID(r), subID(r, "eid"), s.actor(r)))
}

func (s *Server) aliasAdd(w http.ResponseWriter, r *http.Request, sess *session) {
	_, err := s.o.Sources.AddAlias(r.Context(), pathID(r), r.PostFormValue("alias"), s.actor(r))
	s.subResult(w, r, sess, "alias", nil, err)
}

func (s *Server) aliasDelete(w http.ResponseWriter, r *http.Request, sess *session) {
	s.subResult(w, r, sess, "aliasdel", nil, s.o.Sources.RemoveAlias(r.Context(), pathID(r), subID(r, "aid"), s.actor(r)))
}
