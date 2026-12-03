package public

import (
	"context"
	"errors"

	"relay/internal/store"
)

var errDiskReserve = errors.New("insufficient free disk space")

// Serialize the estimate with other inbound commits. Allow for SQLite pages,
// indexes and journals. External writers may still consume space between the
// check and the commit; the sender is only acknowledged after InsertEvents.
func (h *Handler) storeWithReserve(ctx context.Context, sourceID int64, rows []*store.Event) (store.InsertResult, error) {
	h.diskMu.Lock()
	defer h.diskMu.Unlock()
	free, err := h.o.DiskFree(h.o.DataDir)
	if err != nil || free < MinFreeBytes {
		return 0, errDiskReserve
	}
	remaining := free - MinFreeBytes
	for _, ev := range rows {
		size := uint64(16<<10) + uint64(len(ev.Body)) + uint64(len(ev.Query)) + uint64(len(ev.Path)) + uint64(len(ev.EventID))
		for key, value := range ev.Headers {
			size += 6 * (uint64(len(key)) + uint64(len(value)) + 8)
		}
		if size > remaining/2 {
			return 0, errDiskReserve
		}
		remaining -= 2 * size
	}
	return h.o.Store.InsertEventsLimited(ctx, sourceID, rows, h.o.MaxSourcePendingBytes, h.o.MaxPendingBytes)
}
