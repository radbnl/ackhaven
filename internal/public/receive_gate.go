package public

import (
	"context"
	"net/http"
	"time"
)

// IntakeStats counts requests actively processing a body after slot admission.
type IntakeStats struct {
	StartedAt int64 `json:"started_at_unix"`
	Active    int   `json:"active"`
	Limit     int   `json:"limit"`
	Peak      int   `json:"peak_active"`
	PeakAt    int64 `json:"peak_at_unix,omitempty"`
}

func (h *Handler) IntakeStats() IntakeStats {
	h.gateMu.Lock()
	defer h.gateMu.Unlock()
	return h.intake
}

type sourceGate struct {
	slots chan struct{}
	users int
}

func (h *Handler) reserveReceive(ctx context.Context, id int64) (func(), int) {
	h.gateMu.Lock()
	gate := h.gates[id]
	if gate == nil {
		gate = &sourceGate{slots: make(chan struct{}, (cap(h.slots)+1)/2)}
		h.gates[id] = gate
	}
	gate.users++
	h.gateMu.Unlock()
	dropUser := func() {
		h.gateMu.Lock()
		gate.users--
		if gate.users == 0 {
			delete(h.gates, id)
		}
		h.gateMu.Unlock()
	}
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	select {
	case gate.slots <- struct{}{}:
	case <-wait.Done():
		dropUser()
		return nil, http.StatusTooManyRequests
	}
	select {
	case h.slots <- struct{}{}:
		h.gateMu.Lock()
		h.intake.Active++
		if h.intake.Active > h.intake.Peak {
			h.intake.Peak = h.intake.Active
			h.intake.PeakAt = h.o.Now().Unix()
		}
		h.gateMu.Unlock()
		return func() {
			h.gateMu.Lock()
			h.intake.Active--
			h.gateMu.Unlock()
			<-h.slots
			<-gate.slots
			dropUser()
		}, 0
	case <-wait.Done():
		<-gate.slots
		dropUser()
		return nil, http.StatusServiceUnavailable
	}
}
