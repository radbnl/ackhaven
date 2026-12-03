package store

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestLeaseIsExclusiveAndReleasedAfterProcessExit(t *testing.T) {
	const env = "HOOKS_TEST_LEASE_PATH"
	if path := os.Getenv(env); path != "" {
		if _, err := AcquireDeliveryLease(path); err != nil {
			t.Fatal(err)
		}
		os.Exit(0) // Simulate process exit without graceful release.
	}
	path := filepath.Join(t.TempDir(), "queue #1.sqlite")
	st, err := Open(context.Background(), path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	child := exec.Command(os.Args[0], "-test.run=^TestLeaseIsExclusiveAndReleasedAfterProcessExit$")
	child.Env = append(os.Environ(), env+"="+path)
	if out, err := child.CombinedOutput(); err != nil {
		t.Fatalf("lock owner: %s (%v)", out, err)
	}
	first, err := AcquireDeliveryLease(path)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := AcquireDeliveryLease(path); err == nil {
		second.Close()
		t.Fatal("two servers obtained the delivery lease")
	}
	if err := st.ProbeWritable(context.Background(), 1234); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := AcquireDeliveryLease(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
}
