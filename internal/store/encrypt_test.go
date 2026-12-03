package store

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptedQueueAndJournal(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "orders #1%.db")
	key := bytes.Repeat([]byte{0x42}, 32)
	st, err := Open(ctx, path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const marker = "customer-private-message-marker"
	body := []byte(strings.Repeat(marker, 700))
	src := &Source{Name: "shop", Target: "https://shop.test/receiver", Mode: ModeQueue, Enabled: true}
	if err := st.CreateSource(ctx, src, Audit{}); err != nil {
		t.Fatal(err)
	}
	ev := &Event{Source: src.Name, EventID: "order-12", Body: body, Headers: map[string]string{"x-order": marker}, Query: "q=" + marker}
	if _, err := st.InsertEvent(ctx, src.ID, ev); err != nil {
		t.Fatal(err)
	}
	// Rewrite existing pages and inspect the live rollback journal before commit.
	tx, err := st.w.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("UPDATE events SET body=zeroblob(length(body)) WHERE id=?", ev.ID); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{path, path + "-journal"} {
		b, err := os.ReadFile(file)
		if err != nil || len(b) == 0 {
			t.Fatalf("expected populated %s: %v", filepath.Base(file), err)
		}
		if bytes.Contains(b, []byte(marker)) || bytes.Contains(b, []byte("SQLite format 3")) {
			t.Errorf("plaintext found in %s", filepath.Base(file))
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	got, err := st.Event(ctx, ev.ID, -1)
	if err != nil || !bytes.Equal(got.Body, body) || got.Headers["x-order"] != marker || got.Query != ev.Query {
		t.Fatalf("decrypt rollback: %v", err)
	}
}

func TestEncryptCopyAndRestore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path, out := filepath.Join(dir, "legacy.db"), filepath.Join(dir, "encrypted.db")
	key := bytes.Repeat([]byte{0x72}, 32)
	st, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	src := &Source{Name: "shop", Mode: ModeQueue, Enabled: true}
	if err := st.CreateSource(ctx, src, Audit{}); err != nil {
		t.Fatal(err)
	}
	ev := &Event{Source: src.Name, EventID: "order-332", Body: []byte("migration-check-order-332"), Headers: map[string]string{"x-test": "retained"}}
	if _, err := st.InsertEvent(ctx, src.ID, ev); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if db, err := Open(ctx, path, key); err == nil {
		db.Close()
		t.Fatal("opened plaintext queue using a key")
	}
	lease, err := AcquireDeliveryLease(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := EncryptCopy(ctx, path, out, key); err == nil {
		t.Fatal("copied a running queue")
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if err := EncryptCopy(ctx, path, out, key); err != nil {
		t.Fatal(err)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(original, after) {
		t.Fatalf("conversion or refused open modified plaintext queue: %v", err)
	}
	raw, err := os.ReadFile(out)
	if err != nil || len(raw) == 0 || bytes.Contains(raw, ev.Body) {
		t.Fatalf("encrypted output: %v", err)
	}
	if err := EncryptCopy(ctx, path, out, key); err == nil {
		t.Fatal("overwrote an existing destination")
	}
	for _, wrong := range [][]byte{nil, bytes.Repeat([]byte{0xab}, 32)} {
		if db, err := Open(ctx, out, wrong); err == nil {
			db.Close()
			t.Fatal("opened encrypted copy without its key")
		}
	}
	after, err := os.ReadFile(out)
	if err != nil || !bytes.Equal(raw, after) {
		t.Fatalf("refused opens or repeat copy changed destination: %v", err)
	}
	for _, tc := range []struct {
		path string
		key  []byte
	}{{out, key}, {path, nil}} {
		db, err := Open(ctx, tc.path, tc.key)
		if err != nil {
			t.Fatal(err)
		}
		got, err := db.Event(ctx, ev.ID, -1)
		db.Close()
		if err != nil || got.Status != StatusPending || got.EventID != ev.EventID || got.Headers["x-test"] != "retained" || !bytes.Equal(got.Body, ev.Body) {
			t.Fatalf("source or copy lost delivery: %v", err)
		}
	}
}
