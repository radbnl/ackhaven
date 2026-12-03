package cli

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"unicode"

	"relay/internal/debugsend"
)

func registerExtra(c *command, commands map[string]func([]string) error) {
	commands["send"] = c.send
}

// send sends one stored event once to a debug address, under the same
// rules and host list as the admin interface.
func (c *command) send(args []string) error {
	fs := c.flags("send")
	id := fs.Int64("id", 0, "event row ID")
	to := fs.String("to", "", "full URL on a host listed in debug_allowed_hosts")
	withPath := fs.Bool("with-path", false, "append the original path and query")
	keepSecrets := fs.Bool("keep-secrets", false, "include the sender's authorization, cookie and signature headers")
	method := fs.String("method", "", "override the HTTP method")
	if err := parse(fs, args); err != nil {
		return err
	}
	if *id == 0 || *to == "" {
		return usagef("specify --id=N and --to=URL")
	}
	ctx := context.Background()
	cfg, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	sender := debugsend.New(st, cfg.DebugAllowedHosts, []byte(cfg.RelaySecret), c.env.Now)
	res, err := sender.Send(ctx, *id, debugsend.Options{URL: *to, WithPath: *withPath, WithHeaders: true, StripSecrets: !*keepSecrets, Method: *method, IP: "cli"})
	if errors.Is(err, debugsend.ErrRefused) {
		return fmt.Errorf("not sent: %w", err)
	}
	if err != nil {
		return err
	}
	out := c.env.Stdout
	fmt.Fprintf(out, "Sent to %s\nStatus: %d\nDuration: %d ms\n", res.URL, res.StatusCode, res.DurationMs)
	if res.Err != "" {
		fmt.Fprintf(out, "Error: %s\n", res.Err)
	}
	names := make([]string, 0, len(res.Header))
	for name := range res.Header {
		names = append(names, name)
	}
	sort.Strings(names)
	fmt.Fprintln(out, "\nResponse headers:")
	for _, name := range names {
		for _, v := range res.Header[name] {
			fmt.Fprintf(out, "  %s: %s\n", name, terminalText(v))
		}
	}
	fmt.Fprintln(out, "\nResponse body (first 64 KiB):")
	fmt.Fprintf(out, "%s\n", terminalText(string(res.Body)))
	return nil
}

// Keep response text readable on terminals without interpreting remote controls.
func terminalText(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' || (!unicode.IsControl(r) && !unicode.Is(unicode.Cf, r)) {
			return r
		}
		return '�'
	}, s)
}
