package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"regexp"
	"strings"

	"relay/internal/config"
	"relay/internal/forward"
	"relay/internal/store"
)

const (
	headerFieldPrefix = "header:"
	maxTypeLength     = 120
	maxTypeBody       = 2 << 20 // bodies larger than this are not parsed for a type
)

var (
	jsonPathRe = regexp.MustCompile(`^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$`)
	filterRe   = regexp.MustCompile(`^[A-Za-z0-9_.:*?/-]+$`)
)

func validEventField(f string) bool {
	if f == "" {
		return true
	}
	if name, ok := strings.CutPrefix(f, headerFieldPrefix); ok {
		return forward.ValidToken(name)
	}
	return jsonPathRe.MatchString(f)
}

// filterPatterns splits "orders.*, receipts.completed" into its patterns.
func filterPatterns(filter string) []string {
	return strings.FieldsFunc(filter, func(r rune) bool { return r == ',' || r == ' ' || r == '\n' || r == '\t' })
}

func validEventFilter(filter string) bool {
	for _, p := range filterPatterns(filter) {
		if !filterRe.MatchString(p) {
			return false
		}
		if _, err := path.Match(p, "x"); err != nil {
			return false
		}
	}
	return true
}

// MatchFilter reports whether an event type passes a filter. An empty
// filter lets everything through; "*" in a pattern matches any text.
func MatchFilter(filter, eventType string) bool {
	patterns := filterPatterns(filter)
	if len(patterns) == 0 {
		return true
	}
	for _, p := range patterns {
		if globMatch(p, eventType) {
			return true
		}
	}
	return false
}

// globMatch matches * against any run of characters, dots included.
func globMatch(pattern, s string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == s
	}
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	s = s[len(parts[0]):]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(s, part)
		if i < 0 {
			return false
		}
		s = s[i+len(part):]
	}
	return strings.HasSuffix(s, parts[len(parts)-1])
}

// EventType reads the type of an incoming request from the place the source
// names. It only looks; the body is never changed. An unreadable body or a
// missing field gives "".
func (s *Source) EventType(h http.Header, body []byte) string {
	field := s.EventField
	if field == "" {
		return ""
	}
	if name, ok := strings.CutPrefix(field, headerFieldPrefix); ok {
		if s.IsTokenHeader(name) {
			return ""
		}
		return cleanType(h.Get(name))
	}
	if len(body) == 0 || len(body) > maxTypeBody {
		return ""
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return ""
	}
	for _, key := range strings.Split(field, ".") {
		m, ok := v.(map[string]any)
		if !ok {
			return ""
		}
		v = m[key]
	}
	switch t := v.(type) {
	case string:
		return cleanType(t)
	case json.Number:
		return cleanType(t.String())
	case bool:
		return fmt.Sprint(t)
	}
	return ""
}

func cleanType(t string) string {
	t = strings.ToValidUTF8(forward.CleanValue(t), "")
	return forward.Truncate(t, maxTypeLength)
}

// Route is one place an accepted request has to go to.
type Route struct {
	EndpointID int64 // 0: the main target
}

// Routes lists the targets that accept this event type.
func (s *Source) Routes(eventType string) []Route {
	var out []Route
	if MatchFilter(s.EventFilter, eventType) {
		out = append(out, Route{})
	}
	for _, e := range s.Endpoints {
		if e.Enabled && MatchFilter(e.EventFilter, eventType) {
			out = append(out, Route{EndpointID: e.ID})
		}
	}
	return out
}

// Endpoint returns an extra target of this source.
func (s *Source) Endpoint(id int64) (store.Endpoint, bool) {
	for _, e := range s.Endpoints {
		if e.ID == id {
			return e, true
		}
	}
	return store.Endpoint{}, false
}

// AddEndpoint adds an extra target to a source.
func (r *Registry) AddEndpoint(ctx context.Context, sourceID int64, name, target, filter string, actor Actor) (FieldErrors, error) {
	ctx = context.WithoutCancel(ctx) // see mutate
	src, ok := r.ByID(sourceID)
	if !ok {
		return nil, store.ErrNotFound
	}
	fe := FieldErrors{}
	name = strings.TrimSpace(name)
	target = strings.TrimRight(strings.TrimSpace(target), "/")
	filter = strings.TrimSpace(filter)
	if name == "" || len(name) > 60 || forward.CleanValue(name) != name {
		fe["endpoint_name"] = "is required (up to 60 characters)"
	}
	if target == "" {
		fe["endpoint_target"] = "is required"
	} else if err := config.CheckBaseURL(target); err != nil {
		fe["endpoint_target"] = err.Error()
	} else if target == src.Target {
		fe["endpoint_target"] = "matches this source's primary destination"
	}
	if !validEventFilter(filter) {
		fe["endpoint_filter"] = "is not a valid filter (for example: orders.*, receipts.completed)"
	} else if filter != "" && src.EventField == "" {
		fe["endpoint_filter"] = "requires an event type field on this source"
	}
	if len(fe) > 0 {
		return fe, nil
	}
	e := &store.Endpoint{SourceID: sourceID, Name: name, Target: target, EventFilter: filter}
	details := "destination " + target
	if filter != "" {
		details += "; filter " + filter
	}
	if err := r.st.AddEndpoint(ctx, e, r.now().Unix(), r.audit(actor, "additional destination added", src.Name, name+": "+details)); err != nil {
		return nil, err
	}
	return nil, r.Reload(ctx)
}

func (r *Registry) findEndpoint(sourceID, endpointID int64) (*Source, store.Endpoint, error) {
	src, ok := r.ByID(sourceID)
	if !ok {
		return nil, store.Endpoint{}, store.ErrNotFound
	}
	e, ok := src.Endpoint(endpointID)
	if !ok {
		return nil, store.Endpoint{}, store.ErrNotFound
	}
	return src, e, nil
}

// RemoveEndpoint deletes an extra target; store.ErrHasPending while events wait for it.
func (r *Registry) RemoveEndpoint(ctx context.Context, sourceID, endpointID int64, actor Actor) error {
	ctx = context.WithoutCancel(ctx) // see mutate
	src, e, err := r.findEndpoint(sourceID, endpointID)
	if err != nil {
		return err
	}
	if err := r.st.DeleteEndpoint(ctx, endpointID, r.audit(actor, "additional destination removed", src.Name, e.Name)); err != nil {
		return err
	}
	return r.Reload(ctx)
}

func (r *Registry) ToggleEndpoint(ctx context.Context, sourceID, endpointID int64, actor Actor) error {
	ctx = context.WithoutCancel(ctx) // see mutate
	src, e, err := r.findEndpoint(sourceID, endpointID)
	if err != nil {
		return err
	}
	action := "additional destination disabled"
	if !e.Enabled {
		action = "additional destination enabled"
	}
	if err := r.st.SetEndpointEnabled(ctx, endpointID, !e.Enabled, r.audit(actor, action, src.Name, e.Name)); err != nil {
		return err
	}
	return r.Reload(ctx)
}

// AddAlias gives a source one more webhook URL: short name plus a random part.
func (r *Registry) AddAlias(ctx context.Context, sourceID int64, short string, actor Actor) (string, error) {
	ctx = context.WithoutCancel(ctx) // see mutate
	src, ok := r.ByID(sourceID)
	if !ok {
		return "", store.ErrNotFound
	}
	name, err := NewName(short)
	if err != nil {
		return "", FieldErrors{"alias": err.Error()}
	}
	al := &store.Alias{SourceID: sourceID, Name: name}
	if err := r.st.AddAlias(ctx, al, r.now().Unix(), r.audit(actor, "additional URL added", src.Name, name)); err != nil {
		return "", err
	}
	return name, r.Reload(ctx)
}

func (r *Registry) RemoveAlias(ctx context.Context, sourceID, aliasID int64, actor Actor) error {
	ctx = context.WithoutCancel(ctx) // see mutate
	src, ok := r.ByID(sourceID)
	if !ok {
		return store.ErrNotFound
	}
	for _, al := range src.Aliases {
		if al.ID == aliasID {
			if err := r.st.DeleteAlias(ctx, aliasID, r.audit(actor, "additional URL removed", src.Name, al.Name)); err != nil {
				return err
			}
			return r.Reload(ctx)
		}
	}
	return errors.Join(store.ErrNotFound)
}
