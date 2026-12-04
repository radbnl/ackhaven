// Package config loads config.yaml, fills in defaults, expands ${NAME}
// references from the environment and validates the general settings.
package config

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
	"gopkg.in/yaml.v3"
)

// MinSecretLength is the minimum length of RELAY_SECRET.
const MinSecretLength = 32

type Config struct {
	Listen                    string
	AdminListen               string
	PublicBaseURL             string
	DBPath                    string
	DatabaseKey               []byte
	RequireDatabaseEncryption bool
	RelaySecret               string
	MirrorSecret              string
	AdminPasswordHash         string
	StatsAPIToken             string
	AlertURL                  string
	AlertAfterSeconds         int
	KeepDays                  int
	DeliverTimeout            time.Duration
	PassthroughTimeout        time.Duration
	Backoff                   []time.Duration
	RejectStatuses            []int
	MaxBodyBytes              int64
	MaxActiveReceives         int
	RequireSourceVerification bool
	MaxSourcePendingBytes     int64
	MaxPendingBytes           int64
	DebugAllowedHosts         []string
	TrustedProxies            []netip.Prefix
	Sources                   []SourceSeed
}

// SourceSeed is one entry under "sources:" in config.yaml. It is only used
// for the first import; after that the database is leading.
type SourceSeed struct {
	Name                string   `yaml:"name"`
	Target              string   `yaml:"target"`
	Mode                string   `yaml:"mode"`
	Methods             []string `yaml:"methods"`
	IDHeader            string   `yaml:"id_header"`
	ResponseStatus      int      `yaml:"response_status"`
	ResponseBody        string   `yaml:"response_body"`
	ResponseContentType string   `yaml:"response_content_type"`
	VerifyType          string   `yaml:"verify_type"`
	VerifyHeader        string   `yaml:"verify_header"`
	VerifySecret        string   `yaml:"verify_secret"`
	VerifyEncoding      string   `yaml:"verify_encoding"`
	VerifyPrefix        string   `yaml:"verify_prefix"`
	MirrorTarget        string   `yaml:"mirror_target"`
	MirrorUntil         string   `yaml:"mirror_until"`
	MirrorTimeout       string   `yaml:"mirror_timeout"`
	Enabled             *bool    `yaml:"enabled"`
}

// file mirrors config.yaml. Durations are strings so that ${NAME} expansion
// and error messages stay simple.
type file struct {
	RequireDatabaseEncryption bool         `yaml:"require_database_encryption"`
	Listen                    string       `yaml:"listen"`
	AdminListen               string       `yaml:"admin_listen"`
	PublicBaseURL             string       `yaml:"public_base_url"`
	DBPath                    string       `yaml:"db_path"`
	RelaySecret               string       `yaml:"relay_secret"`
	MirrorSecret              string       `yaml:"mirror_secret"`
	AdminPasswordHash         string       `yaml:"admin_password_hash"`
	AlertURL                  string       `yaml:"alert_url"`
	AlertAfterSeconds         int          `yaml:"alert_after_seconds"`
	KeepDays                  int          `yaml:"keep_days"`
	DeliverTimeout            string       `yaml:"deliver_timeout"`
	PassthroughTimeout        string       `yaml:"passthrough_timeout"`
	Backoff                   []string     `yaml:"backoff"`
	RejectStatuses            []int        `yaml:"reject_statuses"`
	MaxBodyBytes              int64        `yaml:"max_body_bytes"`
	MaxActiveReceives         int          `yaml:"max_active_receives"`
	RequireSourceVerification bool         `yaml:"require_source_verification"`
	MaxSourcePendingBytes     int64        `yaml:"max_source_pending_bytes"`
	MaxPendingBytes           int64        `yaml:"max_pending_bytes"`
	DebugAllowedHosts         []string     `yaml:"debug_allowed_hosts"`
	TrustedProxies            []string     `yaml:"trusted_proxies"`
	Sources                   []SourceSeed `yaml:"sources"`
}

func defaults() file {
	return file{
		Listen:                ":8080",
		AdminListen:           "127.0.0.1:8081",
		DBPath:                "/data/relay.sqlite",
		RelaySecret:           "${RELAY_SECRET}",
		MirrorSecret:          "${MIRROR_SECRET}",
		AdminPasswordHash:     "${ADMIN_PASSWORD_HASH}",
		AlertURL:              "${ALERT_URL}",
		AlertAfterSeconds:     900,
		KeepDays:              30,
		DeliverTimeout:        "15s",
		PassthroughTimeout:    "30s",
		Backoff:               []string{"60s", "300s", "1800s", "3600s"},
		RejectStatuses:        []int{400, 401, 403, 410, 422},
		MaxBodyBytes:          20971520,
		MaxActiveReceives:     4,
		MaxSourcePendingBytes: 256 << 20, MaxPendingBytes: 1 << 30,
	}
}

// Load reads and validates the configuration.
func Load(path string, getenv func(string) string) (*Config, error) {
	c, err := Read(path, getenv)
	if err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// Read parses the file and expands the environment references, without
// checking the values. Unknown keys and malformed durations are errors.
func Read(path string, getenv func(string) string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("cannot read configuration file %s: %w", path, err)
	}
	c, err := Parse(data, getenv)
	if err != nil {
		return nil, fmt.Errorf("configuration file %s: %w", path, err)
	}
	return c, nil
}

// Parse is Read for YAML that is already in memory.
func Parse(data []byte, getenv func(string) string) (*Config, error) {
	f := defaults()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("invalid YAML: %w", err)
	}
	expandAll(reflect.ValueOf(&f).Elem(), getenv)

	c := &Config{
		Listen:                    strings.TrimSpace(f.Listen),
		AdminListen:               strings.TrimSpace(f.AdminListen),
		PublicBaseURL:             strings.TrimRight(strings.TrimSpace(f.PublicBaseURL), "/"),
		DBPath:                    strings.TrimSpace(f.DBPath),
		RequireDatabaseEncryption: f.RequireDatabaseEncryption,
		RelaySecret:               f.RelaySecret,
		MirrorSecret:              f.MirrorSecret,
		AdminPasswordHash:         strings.TrimSpace(f.AdminPasswordHash),
		StatsAPIToken:             strings.TrimSpace(getenv("STATS_API_TOKEN")),
		AlertURL:                  strings.TrimSpace(f.AlertURL),
		AlertAfterSeconds:         f.AlertAfterSeconds,
		KeepDays:                  f.KeepDays,
		RejectStatuses:            f.RejectStatuses,
		MaxBodyBytes:              f.MaxBodyBytes,
		MaxActiveReceives:         f.MaxActiveReceives,
		RequireSourceVerification: f.RequireSourceVerification,
		MaxSourcePendingBytes:     f.MaxSourcePendingBytes, MaxPendingBytes: f.MaxPendingBytes,
		Sources: f.Sources,
	}
	var err error
	c.DatabaseKey, err = databaseKey(getenv)
	if err != nil {
		return nil, err
	}
	if c.DeliverTimeout, err = parseDuration("deliver_timeout", f.DeliverTimeout); err != nil {
		return nil, err
	}
	if c.PassthroughTimeout, err = parseDuration("passthrough_timeout", f.PassthroughTimeout); err != nil {
		return nil, err
	}
	for i, s := range f.Backoff {
		d, err := parseDuration("backoff["+strconv.Itoa(i)+"]", s)
		if err != nil {
			return nil, err
		}
		c.Backoff = append(c.Backoff, d)
	}
	for _, raw := range f.TrustedProxies {
		raw = strings.TrimSpace(raw)
		prefix, err := netip.ParsePrefix(raw)
		if err != nil {
			addr, aerr := netip.ParseAddr(raw)
			if aerr != nil {
				return nil, fmt.Errorf("trusted_proxies: %q is not an IP address or CIDR range (for example 173.245.48.0/20)", raw)
			}
			prefix = netip.PrefixFrom(addr, addr.BitLen())
		}
		c.TrustedProxies = append(c.TrustedProxies, prefix.Masked())
	}
	for _, h := range f.DebugAllowedHosts {
		c.DebugAllowedHosts = append(c.DebugAllowedHosts, strings.ToLower(strings.TrimSpace(h)))
	}
	return c, nil
}

// The database key comes from the environment or a mounted secret, outside
// the database volume. Never include a key value in a validation error.
func databaseKey(getenv func(string) string) ([]byte, error) {
	raw := unquote(getenv("DATABASE_ENCRYPTION_KEY"))
	path := unquote(getenv("DATABASE_ENCRYPTION_KEY_FILE"))
	if path != "" {
		if raw != "" {
			return nil, errors.New("set only one of DATABASE_ENCRYPTION_KEY and DATABASE_ENCRYPTION_KEY_FILE")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read DATABASE_ENCRYPTION_KEY_FILE: %w", err)
		}
		raw = strings.TrimSpace(string(data))
	} else if raw == "" {
		return nil, nil
	}
	key, err := hex.DecodeString(raw)
	if err != nil || len(key) != 32 {
		return nil, errors.New("database encryption key must contain 64 hexadecimal characters")
	}
	return key, nil
}

func parseDuration(name, s string) (time.Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(s))
	if err != nil {
		return 0, fmt.Errorf("%s: invalid duration %q (include a unit, for example 15s)", name, s)
	}
	return d, nil
}

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// expand replaces exact ${NAME} references. The replacement is never scanned
// again, so a value that itself contains "$" (a bcrypt hash) stays intact.
func expand(s string, getenv func(string) string) string {
	if !strings.Contains(s, "${") {
		return s
	}
	return envRef.ReplaceAllStringFunc(s, func(m string) string {
		return unquote(getenv(m[2 : len(m)-1]))
	})
}

// unquote drops one pair of surrounding quotes. `docker run --env-file`
// passes them on literally, where Docker Compose strips them.
func unquote(v string) string {
	if len(v) >= 2 && (v[0] == '\'' || v[0] == '"') && v[len(v)-1] == v[0] {
		return v[1 : len(v)-1]
	}
	return v
}

func expandAll(v reflect.Value, getenv func(string) string) {
	switch v.Kind() {
	case reflect.String:
		v.SetString(expand(v.String(), getenv))
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			expandAll(v.Field(i), getenv)
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			expandAll(v.Index(i), getenv)
		}
	}
}

// Validate checks the general settings. Sources are validated on import.
func (c *Config) Validate() error {
	var problems []string
	add := func(format string, a ...any) { problems = append(problems, fmt.Sprintf(format, a...)) }

	if c.RequireDatabaseEncryption && len(c.DatabaseKey) == 0 {
		add("database encryption requires DATABASE_ENCRYPTION_KEY or DATABASE_ENCRYPTION_KEY_FILE")
	}
	if key := hex.EncodeToString(c.DatabaseKey); key != "" && (strings.EqualFold(key, c.RelaySecret) || strings.EqualFold(key, c.MirrorSecret)) {
		add("use a dedicated database key separate from the relay and mirror secrets")
	}
	if len(c.RelaySecret) < MinSecretLength {
		add("RELAY_SECRET is missing or shorter than %d characters", MinSecretLength)
	}
	if err := checkListen(c.Listen); err != nil {
		add("listen: %v", err)
	}
	if err := checkListen(c.AdminListen); err != nil {
		add("admin_listen: %v", err)
	}
	if c.PublicBaseURL != "" {
		if err := CheckBaseURL(c.PublicBaseURL); err != nil {
			add("public_base_url: %v", err)
		}
	}
	if c.DBPath == "" {
		add("db_path is empty")
	}
	if c.AdminPasswordHash != "" {
		if _, err := bcrypt.Cost([]byte(c.AdminPasswordHash)); err != nil {
			add("admin_password_hash is not a valid bcrypt hash; wrap the value in single quotes in .env (ADMIN_PASSWORD_HASH='$2a$...') so Docker Compose preserves the dollar signs")
		}
	}
	if c.AlertURL != "" {
		if err := CheckBaseURL(c.AlertURL, AllowQuery); err != nil {
			add("alert_url: %v", err)
		}
	}
	if c.AlertAfterSeconds < 1 {
		add("alert_after_seconds must be at least 1")
	}
	if c.KeepDays < 1 {
		add("keep_days must be at least 1")
	}
	if c.DeliverTimeout <= 0 {
		add("deliver_timeout must be greater than 0")
	}
	if c.PassthroughTimeout <= 0 {
		add("passthrough_timeout must be greater than 0")
	}
	if len(c.Backoff) == 0 {
		add("backoff must not be empty")
	}
	for _, d := range c.Backoff {
		if d < time.Second {
			add("backoff: each value must be at least 1s (found %s)", d)
		}
	}
	for _, s := range c.RejectStatuses {
		if s < 100 || s > 599 {
			add("reject_statuses: %d is not a valid HTTP status", s)
		}
	}
	if c.MaxActiveReceives < 1 || c.MaxActiveReceives > 64 {
		add("max_active_receives must be between 1 and 64")
	}
	if c.MaxSourcePendingBytes < 1 || c.MaxPendingBytes < c.MaxSourcePendingBytes {
		add("max_source_pending_bytes must be positive and no larger than max_pending_bytes")
	}
	if c.MaxBodyBytes < 1 {
		add("max_body_bytes must be at least 1")
	}
	for _, h := range c.DebugAllowedHosts {
		if !validHostPort(h) {
			add("debug_allowed_hosts: %q is not a host with an optional port (omit scheme, path and spaces)", h)
		}
	}
	if len(problems) > 0 {
		return errors.New("invalid configuration:\n  - " + strings.Join(problems, "\n  - "))
	}
	return nil
}

func checkListen(addr string) error {
	if addr == "" {
		return errors.New("is empty")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%q is not an address in host:port format", addr)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 0 || n > 65535 {
		return fmt.Errorf("%q has an invalid port", addr)
	}
	return nil
}

// URLOption relaxes CheckBaseURL.
type URLOption int

const AllowQuery URLOption = 1

// CheckBaseURL accepts an absolute http(s) URL without credentials, query or
// fragment. Sources reuse it for target and mirror_target.
func CheckBaseURL(raw string, opts ...URLOption) error {
	allowQuery := false
	for _, o := range opts {
		if o == AllowQuery {
			allowQuery = true
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("is not a valid URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New("must start with http:// or https://")
	}
	if u.Host == "" || u.Hostname() == "" || u.Opaque != "" {
		return errors.New("has no host")
	}
	if u.User != nil {
		return errors.New("must not contain a username or password")
	}
	if u.Fragment != "" || strings.Contains(raw, "#") {
		return errors.New("must not contain a fragment (#)")
	}
	if !allowQuery && (u.RawQuery != "" || u.ForceQuery) {
		return errors.New("must not contain a query (?)")
	}
	return nil
}

func validHostPort(h string) bool {
	if h == "" || strings.ContainsAny(h, " \t/\\@?#") {
		return false
	}
	u, err := url.Parse("http://" + h)
	if err != nil || u.Host != h || u.Hostname() == "" || u.Path != "" || u.User != nil {
		return false
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return false
		}
	}
	return true
}
