package deliver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"relay/internal/forward"
	"relay/internal/store"
)

type JanitorOptions struct {
	SampleQueue func(context.Context, int64) error
	Store       *store.Store
	KeepDays    int
	AlertURL    string
	AlertAfter  time.Duration
	Client      *http.Client
	Tick        time.Duration
	Now         func() time.Time
	Log         *slog.Logger
}

// Janitor cleans up every hour and checks every minute whether the oldest
// pending event calls for an alert.
type Janitor struct {
	o           JanitorOptions
	lastSample  time.Time
	lastCleanup time.Time
	lastCheck   time.Time
	lastAlert   time.Time
}

func NewJanitor(o JanitorOptions) *Janitor { return &Janitor{o: o} }

// Run blocks until ctx ends. It ticks often and compares against the
// injected clock, so the hourly and per-minute rhythm follow that clock.
func (j *Janitor) Run(ctx context.Context) {
	ticker := time.NewTicker(j.o.Tick)
	defer ticker.Stop()
	for {
		now := j.o.Now()
		if j.o.SampleQueue != nil && (j.lastSample.IsZero() || now.Sub(j.lastSample) >= store.QueueSampleInterval) {
			j.lastSample = now
			if err := j.o.SampleQueue(ctx, now.Unix()); err != nil && ctx.Err() == nil {
				j.o.Log.Warn("could not record queue sample", "error", err)
			}
		}
		if j.lastCleanup.IsZero() || now.Sub(j.lastCleanup) >= time.Hour {
			j.lastCleanup = now
			j.cleanup(ctx, now)
		}
		if j.lastCheck.IsZero() || now.Sub(j.lastCheck) >= time.Minute {
			j.lastCheck = now
			j.checkAlert(ctx, now)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (j *Janitor) cleanup(ctx context.Context, now time.Time) {
	removed, err := j.o.Store.Cleanup(ctx, now.Unix(), j.o.KeepDays)
	if err != nil {
		if ctx.Err() == nil {
			j.o.Log.Error("cleanup failed", "error", err.Error())
		}
		return
	}
	if removed > 0 {
		j.o.Log.Info("expired events removed", "count", removed, "keep_days", j.o.KeepDays)
	}
}

func (j *Janitor) checkAlert(ctx context.Context, now time.Time) {
	if j.o.AlertURL == "" {
		return
	}
	if !j.lastAlert.IsZero() && now.Sub(j.lastAlert) < time.Hour {
		return
	}
	p, err := j.o.Store.PendingSummary(ctx)
	if err != nil || p.Count == 0 || p.OldestReceivedAt == 0 {
		return
	}
	age := time.Duration(now.Unix()-p.OldestReceivedAt) * time.Second
	if age < j.o.AlertAfter {
		return
	}
	text := fmt.Sprintf("Ackhaven: the oldest event for source %q has been waiting for %s. Total pending: %d.",
		p.OldestSource, Age(age), p.Count)
	payload, _ := json.Marshal(map[string]string{"text": text})

	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, j.o.AlertURL, bytes.NewReader(payload))
	if err != nil {
		j.o.Log.Error("could not build alert: invalid alert_url")
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := j.o.Client.Do(req)
	if err != nil {
		// The URL is a secret (it often is the credential itself): never log it.
		j.o.Log.Warn("alert delivery failed; retrying next minute", "error", forward.SafeError(err))
		return
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		j.o.Log.Warn("alert rejected by recipient; retrying next minute", "status", resp.StatusCode)
		return
	}
	j.lastAlert = now
	j.o.Log.Warn("alert sent: events waiting too long", "source", p.OldestSource,
		"oldest_age_s", int64(age/time.Second), "pending", p.Count)
}

// Age formats a waiting time for people: "45 s", "12 min", "3 h 05 min", "2 d 4 h".
func Age(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	s := int64(d / time.Second)
	switch {
	case s < 60:
		return fmt.Sprintf("%d s", s)
	case s < 3600:
		return fmt.Sprintf("%d min", s/60)
	case s < 86400:
		return fmt.Sprintf("%d h %02d min", s/3600, (s%3600)/60)
	default:
		return fmt.Sprintf("%d d %d h", s/86400, (s%86400)/3600)
	}
}
