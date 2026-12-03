package source

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"relay/internal/config"
	"relay/internal/forward"
	"relay/internal/store"
)

// Input holds the editable fields of a source as text, the way they arrive
// from the form and from config.yaml. One set of rules serves both.
type Input struct {
	Name                string
	Target              string
	Mode                string
	Methods             []string
	IDHeader            string
	ResponseStatus      string
	ResponseBody        string
	ResponseContentType string
	VerifyType          string
	VerifyHeader        string
	VerifySecret        string // empty means: keep what is stored
	VerifyEncoding      string
	VerifyPrefix        string
	MirrorTarget        string
	MirrorUntil         string
	MirrorTimeout       string
	EventField          string
	EventFilter         string
	Concurrency         string
	Enabled             bool
}

// FieldErrors maps a field name to a message for the form.
type FieldErrors map[string]string

func (fe FieldErrors) Error() string {
	keys := make([]string, 0, len(fe))
	for k := range fe {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+": "+fe[k])
	}
	return strings.Join(parts, "; ")
}

const (
	VerifyNone  = "none" // Explicit per-source opt-in. The empty value inherits the installation policy.
	VerifyHMAC  = "hmac_sha256"
	VerifyToken = "token"

	MaxMirrorDays    = 30
	MaxConcurrency   = 20
	maxMirrorTimeout = 30 * time.Second
	maxResponseBody  = 64 * 1024
)

var (
	nameRe      = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	shortNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,45}$`)
	suffixRe    = regexp.MustCompile(`-[0-9a-f]{16}$`)

	// DefaultMethods are the methods a source accepts unless configured otherwise.
	DefaultMethods = []string{"GET", "POST", "PUT", "PATCH", "DELETE"}
	// KnownMethods are the methods that can be allowed at all.
	KnownMethods = []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}

	untilLayouts = []string{"2006-01-02T15:04", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02 15:04:05"}
)

// ValidName reports whether name can be the URL part of a source.
func ValidName(name string) bool { return nameRe.MatchString(name) }

// NewName turns the short name typed by the administrator into
// short + "-" + 16 random hex characters.
func NewName(short string) (string, error) {
	short = strings.TrimSpace(short)
	if !shortNameRe.MatchString(short) {
		return "", errors.New("use 1 to 46 lowercase letters, digits, hyphens or underscores, starting with a letter or digit")
	}
	return short + "-" + randomHex(8), nil
}

// RenewName keeps the readable part of a name and gives it a new random part.
func RenewName(name string) string {
	base := suffixRe.ReplaceAllString(name, "")
	if len(base) > 46 {
		base = base[:46]
	}
	base = strings.TrimRight(base, "-_")
	if base == "" {
		base = "source"
	}
	return base + "-" + randomHex(8)
}

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// validate checks in and returns the row to store. prev is the current row
// when editing (nil when creating); VerifySecretEnc is left to the caller.
// allowPast accepts a mirror_until that has already passed: a source in
// config.yaml must not turn the configuration invalid just because time went by.
func validate(in Input, prev *store.Source, now time.Time, allowPast bool) (store.Source, FieldErrors) {
	fe := FieldErrors{}
	var src store.Source
	if prev != nil {
		src = *prev
	}

	src.Target = strings.TrimRight(strings.TrimSpace(in.Target), "/")
	if src.Target == "" {
		fe["target"] = "is required"
	} else if err := config.CheckBaseURL(src.Target); err != nil {
		fe["target"] = err.Error()
	}

	switch mode := strings.TrimSpace(in.Mode); mode {
	case "", store.ModeQueue:
		src.Mode = store.ModeQueue
	case store.ModePassthrough:
		src.Mode = store.ModePassthrough
	default:
		fe["mode"] = `must be "queue" or "passthrough"`
	}

	src.Methods = nil
	seen := map[string]bool{}
	for _, m := range in.Methods {
		m = strings.ToUpper(strings.TrimSpace(m))
		if m == "" || seen[m] {
			continue
		}
		if !contains(KnownMethods, m) {
			fe["methods"] = fmt.Sprintf("%q is not a supported method", m)
			continue
		}
		seen[m] = true
		src.Methods = append(src.Methods, m)
	}
	if len(src.Methods) == 0 && fe["methods"] == "" {
		src.Methods = append([]string(nil), DefaultMethods...)
	}

	src.IDHeader = strings.TrimSpace(in.IDHeader)
	if src.IDHeader != "" && !forward.ValidToken(src.IDHeader) {
		fe["id_header"] = "is not a valid header name"
	}

	src.ResponseStatus = 0
	if rs := strings.TrimSpace(in.ResponseStatus); rs != "" && rs != "0" {
		n, err := strconv.Atoi(rs)
		if err != nil || n < 200 || n > 299 {
			fe["response_status"] = "must be a status from 200 to 299 (or empty)"
		} else {
			src.ResponseStatus = n
		}
	}
	src.ResponseBody = in.ResponseBody
	if len(src.ResponseBody) > maxResponseBody {
		fe["response_body"] = "is too long (maximum 64 KB)"
	}
	if src.ResponseStatus == 204 && src.ResponseBody != "" {
		fe["response_body"] = "must be empty for status 204"
	}
	src.ResponseContentType = strings.TrimSpace(in.ResponseContentType)
	if src.ResponseContentType != "" {
		if _, _, err := mime.ParseMediaType(src.ResponseContentType); err != nil {
			fe["response_content_type"] = "is not a valid Content-Type"
		}
	}

	src.VerifyType = strings.TrimSpace(in.VerifyType)
	src.VerifyHeader = strings.TrimSpace(in.VerifyHeader)
	src.VerifyEncoding = strings.ToLower(strings.TrimSpace(in.VerifyEncoding))
	src.VerifyPrefix = in.VerifyPrefix
	switch src.VerifyType {
	case "", VerifyNone:
		src.VerifyHeader, src.VerifyEncoding, src.VerifyPrefix = "", "", ""
	case VerifyHMAC, VerifyToken:
		if src.VerifyHeader == "" {
			fe["verify_header"] = "is required when verification is enabled"
		} else if !forward.ValidToken(src.VerifyHeader) {
			fe["verify_header"] = "is not a valid header name"
		}
		if src.VerifyType == VerifyHMAC {
			if src.VerifyEncoding != "base64" && src.VerifyEncoding != "hex" {
				fe["verify_encoding"] = `must be "base64" or "hex"`
			}
		} else {
			src.VerifyEncoding = ""
		}
		if strings.ContainsFunc(src.VerifyPrefix, func(r rune) bool { return r < ' ' || r == 0x7f }) {
			fe["verify_prefix"] = "must not contain control characters"
		}
		hasStored := prev != nil && prev.VerifySecretEnc != "" && needsVerificationSecret(prev.VerifyType)
		if in.VerifySecret == "" && !hasStored {
			fe["verify_secret"] = "is required when verification is enabled"
		}
	default:
		fe["verify_type"] = `must be empty, "none", "hmac_sha256" or "token"`
	}

	src.MirrorTarget = strings.TrimRight(strings.TrimSpace(in.MirrorTarget), "/")
	src.MirrorTimeout = store.DefaultMirrorTimeout
	if mt := strings.TrimSpace(in.MirrorTimeout); mt != "" {
		d, err := parseTimeout(mt)
		if err != nil || d <= 0 || d > maxMirrorTimeout {
			fe["mirror_timeout"] = "must be greater than 0 and no more than 30 seconds (for example 5s)"
		} else {
			src.MirrorTimeout = d
		}
	}
	if src.MirrorTarget == "" {
		src.MirrorUntil = 0
	} else {
		if err := config.CheckBaseURL(src.MirrorTarget); err != nil {
			fe["mirror_target"] = err.Error()
		} else if src.MirrorTarget == src.Target {
			fe["mirror_target"] = "must differ from the primary destination"
		}
		until, err := parseUntil(in.MirrorUntil)
		switch {
		case strings.TrimSpace(in.MirrorUntil) == "":
			fe["mirror_until"] = "is required when a mirror destination is configured"
		case err != nil:
			fe["mirror_until"] = "is not a valid time (use YYYY-MM-DD HH:MM)"
		case until.After(now.Add(MaxMirrorDays * 24 * time.Hour)):
			fe["mirror_until"] = fmt.Sprintf("cannot be more than %d days in the future", MaxMirrorDays)
		default:
			changed := prev == nil || prev.MirrorTarget != src.MirrorTarget || prev.MirrorUntil != until.Unix()
			if changed && !allowPast && !until.After(now) {
				fe["mirror_until"] = "is in the past"
			}
			src.MirrorUntil = until.Unix()
		}
	}

	src.EventField = strings.TrimSpace(in.EventField)
	if src.VerifyType == VerifyToken {
		if src.IDHeader != "" && strings.EqualFold(src.IDHeader, src.VerifyHeader) {
			fe["id_header"] = "choose a different header from the verification token"
		}
		if name, ok := strings.CutPrefix(src.EventField, headerFieldPrefix); ok && strings.EqualFold(name, src.VerifyHeader) {
			fe["event_field"] = "choose a different header from the verification token"
		}
	}
	src.EventFilter = strings.Join(filterPatterns(in.EventFilter), ", ")
	if !validEventField(src.EventField) {
		fe["event_field"] = `must be a JSON field (for example event or data.type) or "header:Name"`
	}
	if !validEventFilter(in.EventFilter) {
		fe["event_filter"] = "is not a valid filter (for example: orders.*, receipts.completed)"
	} else if src.EventFilter != "" && src.EventField == "" {
		fe["event_filter"] = "requires an event type field"
	}

	src.Concurrency = 1
	if c := strings.TrimSpace(in.Concurrency); c != "" {
		n, err := strconv.Atoi(c)
		if err != nil || n < 1 || n > MaxConcurrency {
			fe["concurrency"] = fmt.Sprintf("must be a number from 1 to %d", MaxConcurrency)
		} else {
			src.Concurrency = n
		}
	}

	src.Enabled = in.Enabled
	return src, fe
}

// Check validates the fields of a new source without storing anything.
func Check(in Input, now time.Time) FieldErrors {
	_, fe := validate(in, nil, now, false)
	return fe
}

func parseTimeout(s string) (time.Duration, error) {
	if n, err := strconv.Atoi(s); err == nil {
		return time.Duration(n) * time.Second, nil
	}
	return time.ParseDuration(s)
}

// parseUntil reads a local date and time; RFC 3339 is accepted as well.
func parseUntil(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	for _, layout := range untilLayouts {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Parse(time.RFC3339, s)
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// FromSeed converts an entry from config.yaml.
func FromSeed(seed config.SourceSeed) Input {
	in := Input{
		Name:                strings.TrimSpace(seed.Name),
		Target:              seed.Target,
		Mode:                seed.Mode,
		Methods:             seed.Methods,
		IDHeader:            seed.IDHeader,
		ResponseBody:        seed.ResponseBody,
		ResponseContentType: seed.ResponseContentType,
		VerifyType:          seed.VerifyType,
		VerifyHeader:        seed.VerifyHeader,
		VerifySecret:        seed.VerifySecret,
		VerifyEncoding:      seed.VerifyEncoding,
		VerifyPrefix:        seed.VerifyPrefix,
		MirrorTarget:        seed.MirrorTarget,
		MirrorUntil:         seed.MirrorUntil,
		MirrorTimeout:       seed.MirrorTimeout,
		Enabled:             seed.Enabled == nil || *seed.Enabled,
	}
	if seed.ResponseStatus != 0 {
		in.ResponseStatus = strconv.Itoa(seed.ResponseStatus)
	}
	return in
}

// ValidateSeeds checks the sources in config.yaml without touching the
// database; `relay check-config` and the import both use it.
func ValidateSeeds(seeds []config.SourceSeed, now time.Time) error {
	var problems []string
	seen := map[string]bool{}
	for i, seed := range seeds {
		in := FromSeed(seed)
		label := fmt.Sprintf("sources[%d]", i)
		if in.Name != "" {
			label += " (" + in.Name + ")"
		}
		if !ValidName(in.Name) {
			problems = append(problems, label+": name must match ^[a-z0-9][a-z0-9_-]{0,62}$")
		} else if seen[in.Name] {
			problems = append(problems, label+": duplicate name")
		}
		seen[in.Name] = true
		if _, fe := validate(in, nil, now, true); len(fe) > 0 {
			problems = append(problems, label+": "+fe.Error())
		}
	}
	if len(problems) > 0 {
		return errors.New("invalid sources in the configuration:\n  - " + strings.Join(problems, "\n  - "))
	}
	return nil
}
