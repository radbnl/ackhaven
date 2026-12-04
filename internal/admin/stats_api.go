package admin

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"relay/internal/store"
)

// Only aggregate values belong in this response. Source names can contain the
// unguessable path used by an unsigned webhook.
type deliveryMetrics struct {
	Received    int64 `json:"received"`
	Delivered   int64 `json:"delivered"`
	Rejected    int64 `json:"rejected"`
	Pending     int64 `json:"pending"`
	Attempts    int64 `json:"attempts"`
	AvgDelay    int64 `json:"avg_delay_seconds"`
	MaxDelay    int64 `json:"max_delay_seconds"`
	AvgResponse int64 `json:"avg_response_ms"`
	MaxResponse int64 `json:"max_response_ms"`
}

func metrics(l statLine) deliveryMetrics {
	return deliveryMetrics{Received: l.Received, Delivered: l.Delivered, Rejected: l.Rejected, Pending: l.Pending,
		Attempts: l.Attempts, AvgDelay: l.AvgDelay(), MaxDelay: l.DelayMax, AvgResponse: l.AvgDur(), MaxResponse: l.DurMax}
}

type dailyMetrics struct {
	Date string `json:"date"`
	deliveryMetrics
}

func (s *Server) statsAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	writeError := func(status int, msg string) {
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(map[string]string{"error": msg})
	}
	scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare([]byte(token), []byte(s.o.Cfg.StatsAPIToken)) != 1 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="Ackhaven statistics"`)
		writeError(http.StatusUnauthorized, "A valid stats API token is required.")
		return
	}
	days := 7
	if r.URL.Query().Has("days") {
		days, _ = strconv.Atoi(r.URL.Query().Get("days"))
		if days != 1 && days != 7 && days != 30 {
			writeError(http.StatusBadRequest, "days must be 1, 7 or 30.")
			return
		}
	}
	now := s.o.Now()
	stats, err := s.periodStats(r.Context(), now, days)
	if err != nil {
		s.o.Log.Error("could not load delivery stats", "error", err)
		writeError(http.StatusInternalServerError, "Statistics unavailable.")
		return
	}
	queue, err := s.queueCapacity(r.Context(), now.Unix(), "")
	if err != nil {
		s.o.Log.Error("could not load queue stats", "error", err)
		writeError(http.StatusInternalServerError, "Queue statistics unavailable.")
		return
	}
	daily := make([]dailyMetrics, 0, days)
	for _, d := range stats.byDay {
		daily = append(daily, dailyMetrics{Date: d.Label, deliveryMetrics: metrics(d)})
	}
	var pending, oldest int64
	for _, d := range queue.Destinations {
		pending += d.Pending
		if d.Oldest > 0 && (oldest == 0 || d.Oldest < oldest) {
			oldest = d.Oldest
		}
	}
	var age int64
	if oldest > 0 {
		age = max(0, now.Unix()-oldest)
	}
	snapshot := map[string]any{
		"version": version, "build_id": buildID, "sampled_at": now, "period_start": stats.start, "days": days,
		"keep_days": s.o.Cfg.KeepDays, "totals": metrics(stats.total), "daily": daily,
		"queue": map[string]any{
			"pending": pending, "oldest_age_seconds": age, "global_slots_in_use": queue.InUse, "global_slot_limit": queue.Limit,
			"waiting_for_endpoint_slot": queue.EndpointWait, "waiting_for_global_slot": queue.GlobalWait, "retry_scheduled": queue.Retry,
			"held": queue.Held, "ready": queue.Ready,
		},
	}
	if days == 1 {
		hours, err := s.o.Store.HourlyStats(r.Context(), stats.start.Unix())
		if err != nil {
			s.o.Log.Error("could not load hourly stats", "error", err)
			writeError(http.StatusInternalServerError, "Hourly statistics unavailable.")
			return
		}
		if hours == nil {
			hours = []store.HourStat{}
		}
		snapshot["hourly"] = hours
	}
	json.NewEncoder(w).Encode(snapshot)
}
