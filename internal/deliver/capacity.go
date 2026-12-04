package deliver

type slotAssignment struct {
	key    workerKey
	active bool
}

// An assigned delivery consumes a destination slot even while it waits for
// the shared pool. Track both serial and parallel attempts at that boundary.
func (m *Manager) acquireSlot(w *worker, id int64) bool {
	select {
	case <-w.stop:
		return false
	case <-m.baseCtx.Done():
		return false
	default:
	}
	m.mu.Lock()
	select {
	case m.slots <- struct{}{}:
		m.assigned[id] = slotAssignment{w.key, true}
		m.mu.Unlock()
		return true
	default:
		m.assigned[id] = slotAssignment{w.key, false}
		m.mu.Unlock()
	}
	select {
	case m.slots <- struct{}{}:
		m.mu.Lock()
		m.assigned[id] = slotAssignment{w.key, true}
		m.mu.Unlock()
		return true
	case <-w.stop:
	case <-m.baseCtx.Done():
	}
	m.mu.Lock()
	delete(m.assigned, id)
	m.mu.Unlock()
	return false
}

func (m *Manager) releaseSlot(id int64) {
	m.mu.Lock()
	delete(m.assigned, id)
	<-m.slots
	m.mu.Unlock()
}

type DestinationCapacity struct {
	Assigned  int
	HoldUntil int64
}

type Capacity struct {
	Limit                 int
	ActiveIDs, WaitingIDs []int64
	queues                map[workerKey]DestinationCapacity
}

func (c Capacity) Destination(sourceID, endpointID int64) DestinationCapacity {
	return c.queues[workerKey{sourceID, endpointID}]
}

func (m *Manager) Capacity() Capacity {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := Capacity{Limit: cap(m.slots), queues: make(map[workerKey]DestinationCapacity)}
	for id, a := range m.assigned {
		if a.active {
			c.ActiveIDs = append(c.ActiveIDs, id)
		} else {
			c.WaitingIDs = append(c.WaitingIDs, id)
		}
		q := c.queues[a.key]
		q.Assigned++
		c.queues[a.key] = q
	}
	for k, w := range m.workers {
		w.pmu.Lock()
		hold := w.holdUntil
		w.pmu.Unlock()
		if hold != 0 {
			q := c.queues[k]
			q.HoldUntil = hold
			c.queues[k] = q
		}
	}
	return c
}
