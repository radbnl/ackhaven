// Package cli implements the subcommands of the relay binary. Apart from
// serve they only talk to the database file: there is no channel to the
// running server, which picks up changed rows by itself.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"golang.org/x/crypto/bcrypt"

	"relay/internal/app"
	"relay/internal/config"
	"relay/internal/deliver"
	"relay/internal/source"
	"relay/internal/store"
)

// Env is everything a command needs from the outside world.
type Env struct {
	Args   []string
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Getenv func(string) string
	Now    func() time.Time // nil: time.Now
}

const usage = `Ackhaven webhook relay

Usage: relay [--config=PATH] <command> [options]

Commands:
  serve            Start the listeners and delivery workers
  status           Show pending, delivered and rejected counts by source
  pending          List up to 100 pending events with attempts and last errors
  retry-now        Make all pending events eligible for immediate retry
  replay           Queue events again (--id=N or --source=X [--since=...] [--until=...])
  send             Send one event manually (--id=N --to=URL [--with-path] [--keep-secrets] [--method=X])
  reject           Reject one pending event and unblock its queue (--id=N)
  sources          List sources without exposing verification secrets
  encrypt-db       Copy a stopped plaintext queue to an encrypted database (--out=NEW_PATH)
  check-config     Validate the configuration
  hash-password    Read a password and print its bcrypt hash
  reset-admin      Reset an existing admin password and revoke their sessions (--username=NAME)
  healthcheck      Request /health (used by the Docker health check)

The default configuration file is config.yaml in the working directory.
Set RELAY_CONFIG or use --config to select a different file.
`

const bcryptCost = 12

type command struct {
	env        Env
	configPath string
}

// Run executes one command and returns the process exit code.
func Run(env Env) int {
	if env.Now == nil {
		env.Now = time.Now
	}
	if env.Getenv == nil {
		env.Getenv = os.Getenv
	}
	c := &command{env: env, configPath: "config.yaml"}
	if p := env.Getenv("RELAY_CONFIG"); p != "" {
		c.configPath = p
	}

	global := flag.NewFlagSet("relay", flag.ContinueOnError)
	global.SetOutput(io.Discard)
	global.StringVar(&c.configPath, "config", c.configPath, "")
	if err := global.Parse(env.Args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(env.Stdout, usage)
			return 0
		}
		fmt.Fprintf(env.Stderr, "error: %v\n\n%s", err, usage)
		return 2
	}
	args := global.Args()
	if len(args) == 0 {
		fmt.Fprint(env.Stderr, usage)
		return 2
	}
	name, rest := args[0], args[1:]
	commands := map[string]func([]string) error{
		"serve":         c.serve,
		"status":        c.status,
		"pending":       c.pending,
		"retry-now":     c.retryNow,
		"replay":        c.replay,
		"reject":        c.reject,
		"sources":       c.sources,
		"check-config":  c.checkConfig,
		"encrypt-db":    c.encryptDB,
		"hash-password": c.hashPassword,
		"reset-admin":   c.resetAdmin,
		"healthcheck":   c.healthcheck,
	}
	registerExtra(c, commands)
	if name == "help" {
		fmt.Fprint(env.Stdout, usage)
		return 0
	}
	run, ok := commands[name]
	if !ok {
		fmt.Fprintf(env.Stderr, "error: unknown command %q\n\n%s", name, usage)
		return 2
	}
	err := run(rest)
	var usageErr usageError
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		return 0
	case errors.As(err, &usageErr):
		fmt.Fprintf(env.Stderr, "error: %v\n", err)
		return 2
	default:
		fmt.Fprintf(env.Stderr, "error: %v\n", err)
		return 1
	}
}

type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return usageError{fmt.Sprintf(format, a...)} }

// flags returns a flag set for a subcommand; --config is accepted there too.
func (c *command) flags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet("relay "+name, flag.ContinueOnError)
	fs.SetOutput(c.env.Stderr)
	fs.StringVar(&c.configPath, "config", c.configPath, "path to config.yaml")
	return fs
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usagef("%v", err)
	}
	if fs.NArg() > 0 {
		return usagef("unexpected argument %q", fs.Arg(0))
	}
	return nil
}

func (c *command) loadConfig() (*config.Config, error) {
	return config.Load(c.configPath, c.env.Getenv)
}

// open loads the configuration and opens the database for a command that
// works next to (or instead of) the running server.
func (c *command) open(ctx context.Context) (*config.Config, *store.Store, error) {
	cfg, err := c.loadConfig()
	if err != nil {
		return nil, nil, err
	}
	st, err := store.Open(ctx, cfg.DBPath, cfg.DatabaseKey)
	if err != nil {
		return nil, nil, err
	}
	return cfg, st, nil
}

func (c *command) audit(action, sourceName, details string) store.Audit {
	return store.Audit{At: c.env.Now().Unix(), IP: "cli", Action: action, Source: sourceName, Details: details}
}

func (c *command) serve(args []string) error {
	if err := parse(c.flags("serve"), args); err != nil {
		return err
	}
	cfg, err := c.loadConfig()
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(c.env.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go func() {
		// After the first signal the default behaviour is restored, so a
		// second signal ends the process at once.
		<-ctx.Done()
		stop()
	}()
	return app.Run(ctx, cfg, log)
}

func (c *command) status(args []string) error {
	if err := parse(c.flags("status"), args); err != nil {
		return err
	}
	ctx := context.Background()
	_, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	stats, err := st.Stats(ctx)
	if err != nil {
		return err
	}
	list, err := st.ListSources(ctx)
	if err != nil {
		return err
	}
	now := c.env.Now().Unix()
	known := map[string]*store.Source{}
	names := make([]string, 0, len(list)+len(stats))
	for _, src := range list {
		known[src.Name] = src
		names = append(names, src.Name)
	}
	for name := range stats {
		if known[name] == nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	tw := tabwriter.NewWriter(c.env.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "SOURCE\tPENDING\tDELIVERED\tREJECTED\tOLDEST PENDING\tNOTE")
	var pending int64
	for _, name := range names {
		s := stats[name]
		if s == nil {
			s = &store.SourceStats{}
		}
		pending += s.Pending
		oldest := "-"
		if s.OldestPendingAt > 0 {
			oldest = deliver.Age(time.Duration(now-s.OldestPendingAt) * time.Second)
		}
		note := ""
		switch src := known[name]; {
		case src == nil:
			note = "source missing; delivery stopped"
		case !src.Enabled:
			note = "disabled"
		case src.Paused:
			note = "delivery paused"
		}
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%s\t%s\n", name, s.Pending, s.Delivered, s.Rejected, oldest, note)
	}
	tw.Flush()
	if len(names) == 0 {
		fmt.Fprintln(c.env.Stdout, "(no sources or events)")
	}
	fmt.Fprintf(c.env.Stdout, "\nTotal pending: %d\n", pending)
	return nil
}

func (c *command) pending(args []string) error {
	if err := parse(c.flags("pending"), args); err != nil {
		return err
	}
	ctx := context.Background()
	_, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	events, err := st.ListPending(ctx, "", 100)
	if err != nil {
		return err
	}
	if len(events) == 0 {
		fmt.Fprintln(c.env.Stdout, "No pending events.")
		return nil
	}
	now := c.env.Now().Unix()
	tw := tabwriter.NewWriter(c.env.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSOURCE\tEVENT ID\tRECEIVED\tATTEMPTS\tNEXT ATTEMPT\tLAST ERROR")
	for _, ev := range events {
		next := "now"
		if ev.NextAttemptAt > now {
			next = "in " + deliver.Age(time.Duration(ev.NextAttemptAt-now)*time.Second)
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%d\t%s\t%s\n", ev.ID, ev.Source, oneLine(ev.EventID, 200),
			formatTime(ev.ReceivedAt), ev.Attempts, next, oneLine(ev.LastError, 100))
	}
	tw.Flush()
	if len(events) == 100 {
		fmt.Fprintln(c.env.Stdout, "\n(showing the first 100)")
	}
	return nil
}

func (c *command) retryNow(args []string) error {
	if err := parse(c.flags("retry-now"), args); err != nil {
		return err
	}
	ctx := context.Background()
	_, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	n, err := st.RetryNow(ctx, "", c.env.Now().Unix(), c.audit("retry now", "", "all sources; {n} events"))
	if err != nil {
		return err
	}
	fmt.Fprintf(c.env.Stdout, "%s queued for retry. The running relay will pick up the change within a few seconds.\n", events(n))
	return nil
}

// events formats a count: "1 event", "3 events".
func events(n int64) string {
	if n == 1 {
		return "1 event"
	}
	return fmt.Sprintf("%d events", n)
}

func (c *command) replay(args []string) error {
	fs := c.flags("replay")
	id := fs.Int64("id", 0, "event row ID")
	sourceName := fs.String("source", "", "source name")
	since := fs.String("since", "", `start time (inclusive, local time), for example "2026-12-01 08:00"`)
	until := fs.String("until", "", "end time (exclusive, local time)")
	if err := parse(fs, args); err != nil {
		return err
	}
	if (*id == 0) == (*sourceName == "") {
		return usagef("specify exactly one of --id=N and --source=X")
	}
	if *id != 0 && (*since != "" || *until != "") {
		return usagef("--since and --until require --source")
	}
	f := store.ReplayFilter{ID: *id, Source: *sourceName}
	var err error
	if f.Since, err = parseTime(*since); err != nil {
		return usagef("--since: %v", err)
	}
	if f.Until, err = parseTime(*until); err != nil {
		return usagef("--until: %v", err)
	}
	ctx := context.Background()
	_, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	details := "{n} events"
	if *id != 0 {
		details = fmt.Sprintf("event %d; {n} events", *id)
	} else if *since != "" || *until != "" {
		details = fmt.Sprintf("from %s to %s; {n} events", orDash(*since), orDash(*until))
	}
	n, err := st.Replay(ctx, f, c.env.Now().Unix(), c.audit("replay", *sourceName, details))
	if err != nil {
		return err
	}
	if n == 0 {
		fmt.Fprintln(c.env.Stdout, "No events requeued. Check the filter and whether the source and destination still exist.")
		return nil
	}
	fmt.Fprintf(c.env.Stdout, "%s requeued for delivery.\n", events(n))
	return nil
}

func (c *command) reject(args []string) error {
	fs := c.flags("reject")
	id := fs.Int64("id", 0, "pending event row ID")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *id == 0 {
		return usagef("specify --id=N")
	}
	ctx := context.Background()
	_, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	ev, err := st.Event(ctx, *id, 0)
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("event %d does not exist", *id)
	}
	if err != nil {
		return err
	}
	ok, err := st.RejectPending(ctx, *id, "manually rejected (CLI)",
		c.audit("event rejected", ev.Source, fmt.Sprintf("event %d", *id)))
	if err != nil {
		return err
	}
	if !ok {
		fmt.Fprintf(c.env.Stdout, "Event %d is not pending (status: %s). No changes made.\n", *id, ev.Status)
		return nil
	}
	fmt.Fprintf(c.env.Stdout, "Event %d rejected. Delivery can continue with the next event.\n", *id)
	return nil
}

func (c *command) sources(args []string) error {
	if err := parse(c.flags("sources"), args); err != nil {
		return err
	}
	ctx := context.Background()
	_, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	list, err := st.ListSources(ctx)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		fmt.Fprintln(c.env.Stdout, "No sources configured.")
		return nil
	}
	now := c.env.Now().Unix()
	tw := tabwriter.NewWriter(c.env.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tENABLED\tMODE\tTARGET\tMETHODS\tID HEADER\tVERIFICATION\tFIXED RESPONSE\tMIRROR TARGET")
	for _, src := range list {
		verify := "-"
		if src.VerifyType == source.VerifyNone {
			verify = "unsigned allowed"
		} else if src.VerifyType != "" {
			verify = src.VerifyType + " (" + src.VerifyHeader + ")"
		}
		fixed := "-"
		if src.ResponseStatus != 0 || src.ResponseBody != "" {
			status := src.ResponseStatus
			if status == 0 {
				status = 200
			}
			fixed = fmt.Sprintf("%d", status)
		}
		mirror := "-"
		if src.MirrorTarget != "" {
			mirror = src.MirrorTarget + " until " + formatTime(src.MirrorUntil)
			if src.MirrorUntil <= now {
				mirror += " (expired)"
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", src.Name, yesNo(src.Enabled), src.Mode, src.Target,
			strings.Join(src.Methods, ","), orDash(src.IDHeader), verify, fixed, mirror)
	}
	return tw.Flush()
}

func (c *command) checkConfig(args []string) error {
	if err := parse(c.flags("check-config"), args); err != nil {
		return err
	}
	cfg, err := c.loadConfig()
	if err != nil {
		return err
	}
	if err := source.ValidateSeeds(cfg.Sources, c.env.Now()); err != nil {
		return err
	}
	out := c.env.Stdout
	fmt.Fprintf(out, "Configuration %s is valid.\n\n", c.configPath)
	tw := tabwriter.NewWriter(out, 2, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "listen\t%s\n", cfg.Listen)
	fmt.Fprintf(tw, "admin_listen\t%s\n", cfg.AdminListen)
	fmt.Fprintf(tw, "public_base_url\t%s\n", orDash(cfg.PublicBaseURL))
	fmt.Fprintf(tw, "db_path\t%s\n", cfg.DBPath)
	fmt.Fprintf(tw, "database_encryption_key\t%s\n", setOrNot(len(cfg.DatabaseKey) > 0))
	fmt.Fprintf(tw, "relay_secret\tset (%d bytes)\n", len(cfg.RelaySecret))
	fmt.Fprintf(tw, "mirror_secret\t%s\n", setOrNot(cfg.MirrorSecret != ""))
	fmt.Fprintf(tw, "admin_password_hash\t%s\n", map[bool]string{true: "set", false: "unset; admin interface disabled"}[cfg.AdminPasswordHash != ""])
	fmt.Fprintf(tw, "alert_url\t%s\n", setOrNot(cfg.AlertURL != ""))
	fmt.Fprintf(tw, "alert_after_seconds\t%d\n", cfg.AlertAfterSeconds)
	fmt.Fprintf(tw, "keep_days\t%d\n", cfg.KeepDays)
	fmt.Fprintf(tw, "deliver_timeout\t%s\n", cfg.DeliverTimeout)
	fmt.Fprintf(tw, "passthrough_timeout\t%s\n", cfg.PassthroughTimeout)
	fmt.Fprintf(tw, "backoff\t%s\n", joinDurations(cfg.Backoff))
	fmt.Fprintf(tw, "reject_statuses\t%s\n", strings.Trim(fmt.Sprint(cfg.RejectStatuses), "[]"))
	fmt.Fprintf(tw, "max_active_receives\t%d\n", cfg.MaxActiveReceives)
	fmt.Fprintf(tw, "max_body_bytes\t%d\n", cfg.MaxBodyBytes)
	fmt.Fprintf(tw, "debug_allowed_hosts\t%s\n", orDash(strings.Join(cfg.DebugAllowedHosts, ", ")))
	fmt.Fprintf(tw, "sources (initial import)\t%d\n", len(cfg.Sources))
	return tw.Flush()
}

func (c *command) hashPassword(args []string) error {
	fs := flag.NewFlagSet("relay hash-password", flag.ContinueOnError)
	fs.SetOutput(c.env.Stderr)
	if err := parse(fs, args); err != nil {
		return err
	}
	pw, err := readPassword(c.env.Stdin, c.env.Stderr)
	if err != nil {
		return err
	}
	switch {
	case len(pw) == 0:
		return errors.New("password is empty")
	case len(pw) > 72:
		return errors.New("password exceeds the bcrypt limit of 72 bytes")
	}
	hash, err := bcrypt.GenerateFromPassword(pw, bcryptCost)
	if err != nil {
		return err
	}
	fmt.Fprintln(c.env.Stdout, string(hash))
	fmt.Fprintf(c.env.Stderr, "\nAdd this line to .env. Keep the single quotes so Docker Compose preserves the dollar signs:\nADMIN_PASSWORD_HASH='%s'\n", hash)
	return nil
}

// healthcheck asks the local public listener for /health. An image without
// shell or curl has no other way to run a HEALTHCHECK.
func (c *command) healthcheck(args []string) error {
	if err := parse(c.flags("healthcheck"), args); err != nil {
		return err
	}
	cfg, err := config.Read(c.configPath, c.env.Getenv)
	if err != nil {
		return err
	}
	host, port, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return fmt.Errorf("invalid listen address %q", cfg.Listen)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort(host, port) + "/health")
	if err != nil {
		return errors.New("cannot reach /health")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("/health returned status %d", resp.StatusCode)
	}
	fmt.Fprintln(c.env.Stdout, "ok")
	return nil
}

var timeLayouts = []string{"2006-01-02 15:04:05", "2006-01-02 15:04", "2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02"}

// parseTime reads a local date and time; empty means "no bound".
func parseTime(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	for _, layout := range timeLayouts {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.Unix(), nil
		}
	}
	return 0, fmt.Errorf("%q is not a valid time (use \"YYYY-MM-DD HH:MM\")", s)
}

func formatTime(unix int64) string {
	if unix <= 0 {
		return "-"
	}
	return time.Unix(unix, 0).Format("2006-01-02 15:04:05")
}

func oneLine(s string, max int) string {
	s = strings.Join(strings.Fields(terminalText(s)), " ")
	if runes := []rune(s); len(runes) > max {
		return string(runes[:max]) + "…"
	}
	return s
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func setOrNot(b bool) string {
	if b {
		return "set"
	}
	return "unset"
}

func joinDurations(ds []time.Duration) string {
	parts := make([]string, len(ds))
	for i, d := range ds {
		parts[i] = d.String()
	}
	return strings.Join(parts, ", ")
}

func (c *command) encryptDB(args []string) error {
	fs := c.flags("encrypt-db")
	out := fs.String("out", "", "new encrypted database path")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *out == "" {
		return usagef("encrypt-db requires --out=NEW_PATH")
	}
	cfg, err := c.loadConfig()
	if err != nil {
		return err
	}
	if len(cfg.DatabaseKey) == 0 {
		return errors.New("encrypt-db requires DATABASE_ENCRYPTION_KEY or DATABASE_ENCRYPTION_KEY_FILE")
	}
	if err := store.EncryptCopy(context.Background(), cfg.DBPath, *out, cfg.DatabaseKey); err != nil {
		return err
	}
	fmt.Fprintf(c.env.Stdout, "Verified encrypted copy at %s. Set db_path to this file before restarting Ackhaven.\n", *out)
	return nil
}
