package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"golang.org/x/crypto/bcrypt"

	"relay/internal/store"
)

func (c *command) resetAdmin(args []string) error {
	fs := c.flags("reset-admin")
	name := fs.String("username", "", "existing administrator username")
	if err := parse(fs, args); err != nil {
		return err
	}
	username := strings.ToLower(strings.TrimSpace(*name))
	if username == "" {
		return usagef("specify --username=NAME")
	}

	password, err := readPasswordInput(c.env.Stdin, c.env.Stderr, true)
	if err != nil {
		return err
	}
	defer clear(password)
	return c.recoverAdmin(username, password)
}

func (c *command) recoverAdmin(username string, password []byte) error {
	if len(password) < 12 || len(password) > 72 {
		return errors.New("password must be between 12 and 72 bytes")
	}
	hash, err := bcrypt.GenerateFromPassword(password, bcryptCost)
	if err != nil {
		return err
	}

	ctx := context.Background()
	_, st, err := c.open(ctx)
	if err != nil {
		return err
	}
	defer st.Close()
	audit := c.audit("admin account recovered", "", username)
	if err := st.ResetAdmin(ctx, username, hash, audit); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("administrator %q does not exist", username)
		}
		return err
	}
	fmt.Fprintf(c.env.Stdout, "Password reset for %s. The account is enabled and all its sessions have been revoked.\n", username)
	return nil
}
