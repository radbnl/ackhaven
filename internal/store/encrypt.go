package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"modernc.org/sqlite/vfs/xts"
)

// EncryptCopy converts a stopped plaintext queue into a separate encrypted
// database. Publish only a verified copy and never replace an existing file.
func EncryptCopy(ctx context.Context, source, output string, key []byte) error {
	name, cipher, err := xts.Register("", key)
	if err != nil {
		return err
	}
	defer cipher.Close()
	lease, err := AcquireDeliveryLease(source)
	if err != nil {
		return err
	}
	defer lease.Close()
	if _, err := os.Lstat(output); err == nil {
		return fmt.Errorf("output %s already exists", output)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	src, err := databaseURI(source)
	if err != nil {
		return err
	}
	// The source connection is plaintext. Keep any working tables in RAM.
	src.RawQuery = "mode=ro&_pragma=temp_store(MEMORY)&_pragma=busy_timeout(5000)&_pragma=synchronous(FULL)"
	db, err := sql.Open("sqlite", src.String())
	if err != nil {
		return err
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, "SELECT id FROM events LIMIT 0"); err != nil {
		return fmt.Errorf("cannot read the plaintext Ackhaven queue: %w", err)
	}

	tmp, err := os.CreateTemp(filepath.Dir(output), ".ackhaven-encrypt-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Close(); err != nil {
		return err
	}
	dest, err := databaseURI(tmp.Name())
	if err != nil {
		return err
	}
	dest.RawQuery = "vfs=" + name
	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", dest.String()); err != nil {
		return fmt.Errorf("copy into encrypted database: %w", err)
	}

	copyDB, err := sql.Open("sqlite", dest.String()+"&mode=ro")
	if err != nil {
		return err
	}
	var result string
	checkErr := copyDB.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&result)
	if err := errors.Join(checkErr, copyDB.Close()); err != nil {
		return fmt.Errorf("verify encrypted copy: %w", err)
	}
	if result != "ok" {
		return errors.New("encrypted copy failed SQLite integrity_check")
	}
	return os.Link(tmp.Name(), output)
}
