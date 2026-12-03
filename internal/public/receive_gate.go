package public

import (
	"context"
	"net/http"
	"time"
)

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
		return func() { <-h.slots; <-gate.slots; dropUser() }, 0
	case <-wait.Done():
		<-gate.slots
		dropUser()
		return nil, http.StatusServiceUnavailable
	}
}
