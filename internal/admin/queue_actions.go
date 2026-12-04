package admin

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"relay/internal/store"
)

const queuePageSize = 200

func (s *Server) queueRemoveSelected(w http.ResponseWriter, r *http.Request, sess *session) {
	raw := r.PostForm["delivery"]
	if len(raw) == 0 || len(raw) > queuePageSize {
		s.message(w, sess, http.StatusBadRequest, "Select deliveries from the displayed queue.")
		return
	}
	seen := make(map[int64]bool)
	var ids []int64
	for _, v := range raw {
		id, err := strconv.ParseInt(v, 10, 64)
		if err != nil || id < 1 {
			s.message(w, sess, http.StatusBadRequest, "Invalid delivery number.")
			return
		}
		if !seen[id] {
			ids = append(ids, id)
			seen[id] = true
		}
	}
	source := r.PostFormValue("source")
	back := url.URL{Path: "/queue"}
	params := url.Values{}
	if source != "" {
		params.Set("source", source)
		back.RawQuery = params.Encode()
	}
	if r.PostFormValue("confirm") != "1" {
		s.render(w, http.StatusOK, "confirm", page{Title: "Remove selected deliveries", Nav: "queue", CSRF: sess.csrf, Data: map[string]any{
			"Question": fmt.Sprintf("Stop future retries for %d selected deliveries? Requests already in progress can still finish.", len(ids)),
			"Action":   "/queue/remove", "Back": back.String(), "Selected": ids, "Source": source,
		}})
		return
	}
	n, err := s.o.Store.RejectSelected(r.Context(), ids, source, s.audit(r, "event rejected", source, "bulk queue removal"))
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	if n > 0 {
		s.o.Deliver.WakeAll()
	}
	params.Set("removed", strconv.Itoa(n))
	back.RawQuery = params.Encode()
	http.Redirect(w, r, back.String(), http.StatusSeeOther)
}

func (s *Server) eventAcknowledge(w http.ResponseWriter, r *http.Request, sess *session) {
	id := pathID(r)
	ev, err := s.o.Store.Event(r.Context(), id, 0)
	if errors.Is(err, store.ErrNotFound) {
		s.message(w, sess, http.StatusNotFound, "This delivery no longer exists.")
		return
	}
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	if ev.Status != store.StatusRejected {
		s.message(w, sess, http.StatusConflict, "Only rejected deliveries can be acknowledged.")
		return
	}
	undo := r.PostFormValue("undo") == "1"
	action := "rejection acknowledged"
	if undo {
		action = "rejection acknowledgement undone"
	}
	if err := s.o.Store.SetAcknowledged(r.Context(), id, undo, s.audit(r, action, ev.Source, fmt.Sprintf("event %d", id))); err != nil {
		s.fail(w, sess, err)
		return
	}
	if r.PostForm.Has("list_query") {
		filters, _ := url.ParseQuery(r.PostFormValue("list_query"))
		filters.Set("status", store.StatusRejected)
		back := url.URL{Path: "/events", RawQuery: filters.Encode(), Fragment: fmt.Sprintf("webhook-%d", ev.ReceiptID)}
		http.Redirect(w, r, back.String(), http.StatusSeeOther)
		return
	}
	http.Redirect(w, r, fmt.Sprintf("/events/%d", id), http.StatusSeeOther)
}
