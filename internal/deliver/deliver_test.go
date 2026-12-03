package deliver

import (
	"strings"
	"testing"
	"time"
)

// The last backoff value keeps applying, without a maximum number of attempts.
func TestBackoffKeepsLastValue(t *testing.T) {
	m := &Manager{o: Options{Backoff: []time.Duration{60 * time.Second, 300 * time.Second, 1800 * time.Second, 3600 * time.Second}}}
	want := map[int]time.Duration{1: 60 * time.Second, 2: 300 * time.Second, 3: 1800 * time.Second, 4: 3600 * time.Second, 5: 3600 * time.Second, 500: 3600 * time.Second}
	for n, d := range want {
		if got := m.backoff(n); got != d {
			t.Errorf("after attempt %d: %s, expected %s", n, got, d)
		}
	}
}

func TestStatusErrorIsLimitedTo300Characters(t *testing.T) {
	if got := statusError(502, ""); got != "HTTP 502" {
		t.Errorf("without a response: %q", got)
	}
	long := strings.Repeat("é", 500)
	got := statusError(500, long)
	if want := "HTTP 500: " + strings.Repeat("é", 300); got != want {
		t.Errorf("long response: %d characters", len([]rune(got)))
	}
	if got := statusError(500, "ok\xff"); got != "HTTP 500: ok�" {
		t.Errorf("invalid UTF-8: %q", got)
	}
}

func TestAge(t *testing.T) {
	cases := map[time.Duration]string{
		45 * time.Second:              "45 s",
		12 * time.Minute:              "12 min",
		3*time.Hour + 5*time.Minute:   "3 h 05 min",
		50*time.Hour + 30*time.Minute: "2 d 2 h",
		-time.Second:                  "0 s",
	}
	for d, want := range cases {
		if got := Age(d); got != want {
			t.Errorf("Age(%s) = %q, expected %q", d, got, want)
		}
	}
}
