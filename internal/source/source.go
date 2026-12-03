// Package source owns everything about sources: the validation rules, the
// encrypted verify secret and the in-memory register the listeners read.
package source

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"relay/internal/config"
	"relay/internal/store"
)

// Source is an immutable snapshot of one source. The decrypted secret sits
// in unexported fields, out of reach of templates and log attributes.
type Source struct {
	store.Source
	Endpoints []store.Endpoint // extra targets
	Aliases   []store.Alias    // extra webhook URLs
	secret    []byte
	secretOK  bool
}

func (s *Source) Allows(method string) bool { return contains(s.Methods, method) }

// FixedResponse returns the fixed answer for the sender, if one is set.
func (s *Source) FixedResponse() (status int, contentType, body string, ok bool) {
	if s.ResponseStatus == 0 && s.ResponseBody == "" {
		return 0, "", "", false
	}
	status = s.ResponseStatus
	if status == 0 {
		status = 200
	}
	contentType = s.ResponseContentType
	if contentType == "" {
		contentType = "text/plain; charset=utf-8"
	}
	return status, contentType, s.ResponseBody, true
}

// MirrorActive reports whether copies should still go to the mirror target.
func (s *Source) MirrorActive(now time.Time) bool {
	return s.MirrorTarget != "" && now.Unix() < s.MirrorUntil
}

// SecretUsable is false when verify is configured but the stored secret
// cannot be decrypted, which happens after RELAY_SECRET was changed.
func (s *Source) SecretUsable() bool { return !needsVerificationSecret(s.VerifyType) || s.secretOK }

// Actor identifies who performs a change, for audit_log.
type Actor struct{ IP string }

type Registry struct {
	st  *store.Store
	box *Box
	now func() time.Time
	log *slog.Logger

	mu     sync.RWMutex
	byName map[string]*Source
	byID   map[int64]*Source
	all    []*Source
	subs   []func([]*Source)

	// reloadMu makes "read from the database, swap, notify" one step, so an
	// older reload can never overwrite a newer one.
	reloadMu sync.Mutex
}

func NewRegistry(st *store.Store, box *Box, now func() time.Time, log *slog.Logger) *Registry {
	return &Registry{st: st, box: box, now: now, log: log, byName: map[string]*Source{}, byID: map[int64]*Source{}}
}

// Subscribe registers fn to be called with the full list after every reload.
func (r *Registry) Subscribe(fn func([]*Source)) {
	r.mu.Lock()
	r.subs = append(r.subs, fn)
	r.mu.Unlock()
}

func (r *Registry) ByName(name string) (*Source, bool) {
	r.mu.RLock()
	s, ok := r.byName[name]
	r.mu.RUnlock()
	return s, ok
}

func (r *Registry) ByID(id int64) (*Source, bool) {
	r.mu.RLock()
	s, ok := r.byID[id]
	r.mu.RUnlock()
	return s, ok
}

// All returns the current snapshot, ordered by name. Callers must not modify it.
func (r *Registry) All() []*Source {
	r.mu.RLock()
	all := r.all
	r.mu.RUnlock()
	return all
}

// Reload reads the sources from the database and replaces the snapshot.
func (r *Registry) Reload(ctx context.Context) error {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	rows, err := r.st.ListSources(ctx)
	if err != nil {
		return err
	}
	endpoints, err := r.st.ListEndpoints(ctx)
	if err != nil {
		return err
	}
	aliases, err := r.st.ListAliases(ctx)
	if err != nil {
		return err
	}
	byName := make(map[string]*Source, len(rows))
	byID := make(map[int64]*Source, len(rows))
	all := make([]*Source, 0, len(rows))
	for _, row := range rows {
		s := &Source{Source: *row}
		if needsVerificationSecret(row.VerifyType) {
			plain, err := r.box.Open(row.VerifySecretEnc)
			switch {
			case err != nil:
				r.log.Error("could not decrypt verification secret; this source will return 500 until the secret is reset",
					"source", row.Name, "error", err.Error())
			case len(plain) == 0:
				r.log.Error("missing verification secret; this source will return 500 until a secret is set", "source", row.Name)
			default:
				s.secret, s.secretOK = plain, true
			}
		}
		for _, e := range endpoints {
			if e.SourceID == s.ID {
				s.Endpoints = append(s.Endpoints, e)
			}
		}
		for _, al := range aliases {
			if al.SourceID == s.ID {
				s.Aliases = append(s.Aliases, al)
				byName[al.Name] = s
			}
		}
		byName[s.Name], byID[s.ID] = s, s
		all = append(all, s)
	}
	r.mu.Lock()
	r.byName, r.byID, r.all = byName, byID, all
	subs := append([]func([]*Source){}, r.subs...)
	r.mu.Unlock()
	for _, fn := range subs {
		fn(all)
	}
	return nil
}

// mutate: every change detaches from the caller's context. A request that
// is aborted between the database commit and the reload would otherwise
// leave the register stale: the source would answer 404 on both its old and
// its new name and its deliverer would look under the wrong one.

func (r *Registry) audit(actor Actor, action, sourceName, details string) store.Audit {
	return store.Audit{At: r.now().Unix(), IP: actor.IP, Action: action, Source: sourceName, Details: details}
}

// Create adds a source under in.Name. Validation problems come back as
// FieldErrors; err is reserved for failures of the database.
func (r *Registry) Create(ctx context.Context, in Input, actor Actor) (*Source, FieldErrors, error) {
	ctx = context.WithoutCancel(ctx) // see mutate
	now := r.now()
	name := strings.TrimSpace(in.Name)
	row, fe := validate(in, nil, now, false)
	if !ValidName(name) {
		fe["name"] = "must match ^[a-z0-9][a-z0-9_-]{0,62}$"
	}
	if len(fe) > 0 {
		return nil, fe, nil
	}
	row.Name = name
	if needsVerificationSecret(row.VerifyType) {
		enc, err := r.box.Seal(in.VerifySecret)
		if err != nil {
			return nil, nil, err
		}
		row.VerifySecretEnc = enc
	}
	row.CreatedAt, row.UpdatedAt = now.Unix(), now.Unix()
	err := r.st.CreateSource(ctx, &row, r.audit(actor, "source added", name, describe(nil, &row, false)))
	if errors.Is(err, store.ErrNameTaken) {
		return nil, FieldErrors{"name": "a source with this name already exists"}, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if err := r.Reload(ctx); err != nil {
		return nil, nil, err
	}
	src, _ := r.ByID(row.ID)
	return src, nil, nil
}

// Update changes every field except the name. An empty VerifySecret keeps
// the stored secret.
func (r *Registry) Update(ctx context.Context, id int64, in Input, actor Actor) (FieldErrors, error) {
	ctx = context.WithoutCancel(ctx) // see mutate
	cur, ok := r.ByID(id)
	if !ok {
		return nil, store.ErrNotFound
	}
	now := r.now()
	prev := cur.Source
	row, fe := validate(in, &prev, now, false)
	if len(fe) > 0 {
		return fe, nil
	}
	secretChanged := false
	switch {
	case !needsVerificationSecret(row.VerifyType):
		secretChanged = prev.VerifySecretEnc != ""
		row.VerifySecretEnc = ""
	case in.VerifySecret != "":
		enc, err := r.box.Seal(in.VerifySecret)
		if err != nil {
			return nil, err
		}
		row.VerifySecretEnc = enc
		secretChanged = true
	}
	row.UpdatedAt = now.Unix()
	if err := r.st.UpdateSource(ctx, &row, r.audit(actor, "source updated", row.Name, describe(&prev, &row, secretChanged))); err != nil {
		return nil, err
	}
	return nil, r.Reload(ctx)
}

func (r *Registry) SetEnabled(ctx context.Context, id int64, enabled bool, actor Actor) error {
	ctx = context.WithoutCancel(ctx) // see mutate
	cur, ok := r.ByID(id)
	if !ok {
		return store.ErrNotFound
	}
	action := "source disabled"
	if enabled {
		action = "source enabled"
	}
	if err := r.st.SetSourceEnabled(ctx, id, enabled, r.now().Unix(), r.audit(actor, action, cur.Name, "")); err != nil {
		return err
	}
	return r.Reload(ctx)
}

// SetPaused pauses or resumes delivery; the source keeps accepting webhooks.
func (r *Registry) SetPaused(ctx context.Context, id int64, paused bool, actor Actor) error {
	ctx = context.WithoutCancel(ctx) // see mutate
	cur, ok := r.ByID(id)
	if !ok {
		return store.ErrNotFound
	}
	action := "delivery resumed"
	if paused {
		action = "delivery paused"
	}
	if err := r.st.SetSourcePaused(ctx, id, paused, r.now().Unix(), r.audit(actor, action, cur.Name, "")); err != nil {
		return err
	}
	return r.Reload(ctx)
}

// Rename gives the source a new random URL part. Its events move along.
func (r *Registry) Rename(ctx context.Context, id int64, actor Actor) (*Source, error) {
	ctx = context.WithoutCancel(ctx) // see mutate
	cur, ok := r.ByID(id)
	if !ok {
		return nil, store.ErrNotFound
	}
	var err error
	for try := 0; try < 3; try++ {
		newName := RenewName(cur.Name)
		_, err = r.st.RenameSource(ctx, id, newName, r.now().Unix(),
			r.audit(actor, "new URL generated", newName, "previous name: "+cur.Name+"; {n} events moved"))
		if !errors.Is(err, store.ErrNameTaken) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	if err := r.Reload(ctx); err != nil {
		return nil, err
	}
	src, _ := r.ByID(id)
	return src, nil
}

// Delete removes a source; store.ErrHasPending when events are still waiting.
func (r *Registry) Delete(ctx context.Context, id int64, actor Actor) error {
	ctx = context.WithoutCancel(ctx) // see mutate
	cur, ok := r.ByID(id)
	if !ok {
		return store.ErrNotFound
	}
	if err := r.st.DeleteSource(ctx, id, r.audit(actor, "source deleted", cur.Name, "")); err != nil {
		return err
	}
	return r.Reload(ctx)
}

// Import performs the one-time import of the sources in config.yaml. It
// returns how many were imported (0 when the database is already leading).
func (r *Registry) Import(ctx context.Context, seeds []config.SourceSeed) (int, error) {
	if len(seeds) == 0 {
		return 0, nil
	}
	now := r.now()
	rows := make([]*store.Source, 0, len(seeds))
	var invalid error
	if invalid = ValidateSeeds(seeds, now); invalid == nil {
		for _, seed := range seeds {
			in := FromSeed(seed)
			row, _ := validate(in, nil, now, true)
			row.Name = in.Name
			if needsVerificationSecret(row.VerifyType) {
				enc, err := r.box.Seal(in.VerifySecret)
				if err != nil {
					return 0, err
				}
				row.VerifySecretEnc = enc
			}
			rows = append(rows, &row)
		}
	}
	existing, err := r.st.ListSources(ctx)
	if err != nil {
		return 0, err
	}
	if len(existing) > 0 {
		r.log.Info("config.yaml contains sources; the database is authoritative and they will not be imported again",
			"configured_count", len(seeds))
		return 0, nil
	}
	if invalid != nil {
		return 0, invalid
	}
	imported, err := r.st.ImportSources(ctx, rows, now.Unix(),
		store.Audit{At: now.Unix(), IP: "systeem", Action: "sources imported", Details: "{n} sources from config.yaml"})
	if err != nil {
		return 0, err
	}
	if !imported {
		r.log.Info("initial import already completed; sources in config.yaml are ignored")
		return 0, nil
	}
	r.log.Info("sources imported from config.yaml; the database is now authoritative", "count", len(rows))
	return len(rows), nil
}

// describe summarises a change for audit_log. It names fields, never secrets.
func describe(prev, cur *store.Source, secretChanged bool) string {
	if prev == nil {
		parts := []string{"mode " + cur.Mode, "destination " + cur.Target}
		if cur.VerifyType != "" {
			parts = append(parts, "verify "+cur.VerifyType)
		}
		if cur.MirrorTarget != "" {
			parts = append(parts, mirrorText(cur))
		}
		return strings.Join(parts, "; ")
	}
	var parts []string
	if prev.Target != cur.Target {
		parts = append(parts, "destination changed to "+cur.Target)
	}
	if prev.Mode != cur.Mode {
		parts = append(parts, "mode changed to "+cur.Mode)
	}
	if strings.Join(prev.Methods, ",") != strings.Join(cur.Methods, ",") {
		parts = append(parts, "methods changed to "+strings.Join(cur.Methods, ","))
	}
	if prev.IDHeader != cur.IDHeader {
		parts = append(parts, "id_header")
	}
	if prev.ResponseStatus != cur.ResponseStatus || prev.ResponseBody != cur.ResponseBody || prev.ResponseContentType != cur.ResponseContentType {
		parts = append(parts, "fixed response")
	}
	if prev.VerifyType != cur.VerifyType || prev.VerifyHeader != cur.VerifyHeader || prev.VerifyEncoding != cur.VerifyEncoding || prev.VerifyPrefix != cur.VerifyPrefix {
		if cur.VerifyType == "" {
			parts = append(parts, "verification reset to installation default")
		} else {
			parts = append(parts, "verification settings ("+cur.VerifyType+")")
		}
	}
	if secretChanged {
		parts = append(parts, "verify_secret changed")
	}
	if prev.MirrorTarget != cur.MirrorTarget || prev.MirrorUntil != cur.MirrorUntil || prev.MirrorTimeout != cur.MirrorTimeout {
		parts = append(parts, mirrorText(cur))
	}
	if prev.EventField != cur.EventField || prev.EventFilter != cur.EventFilter {
		parts = append(parts, "event type and filter")
	}
	if prev.Concurrency != cur.Concurrency {
		parts = append(parts, fmt.Sprintf("concurrent deliveries set to %d", cur.Concurrency))
	}
	if prev.Enabled != cur.Enabled {
		if cur.Enabled {
			parts = append(parts, "enabled")
		} else {
			parts = append(parts, "disabled")
		}
	}
	if len(parts) == 0 {
		return "no changes"
	}
	return strings.Join(parts, "; ")
}

func mirrorText(s *store.Source) string {
	if s.MirrorTarget == "" {
		return "mirror disabled"
	}
	return fmt.Sprintf("mirror %s until %s", s.MirrorTarget, time.Unix(s.MirrorUntil, 0).Format("2006-01-02 15:04"))
}
