package admin

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"

	"relay/internal/debugsend"
	"relay/internal/store"
)

// DebugSender is the manual-send feature as the screens see it.
type DebugSender interface {
	Enabled() bool
	Hosts() []string
	Send(ctx context.Context, eventRowID int64, o debugsend.Options) (debugsend.Result, error)
}

type debugView struct {
	debugsend.Result
	HeaderText string
	BodyText   string
}

// eventSend sends the event once and shows the result right away; the
// answer of the target is not stored anywhere.
func (s *Server) eventSend(w http.ResponseWriter, r *http.Request, sess *session) {
	scheme, host, path := r.PostFormValue("scheme"), r.PostFormValue("host"), strings.TrimSpace(r.PostFormValue("path"))
	if path != "" && !strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "?") {
		path = "/" + path
	}
	o := debugsend.Options{
		URL: scheme + "://" + host + path, WithPath: r.PostFormValue("with_path") != "", WithHeaders: r.PostFormValue("with_headers") != "",
		StripSecrets: r.PostFormValue("strip_secrets") != "", Method: r.PostFormValue("method"), IP: clientIP(r),
	}
	form := map[string]any{"Scheme": scheme, "Host": host, "PathQuery": path, "WithPath": o.WithPath, "NoHeaders": !o.WithHeaders,
		"KeepSecrets": !o.StripSecrets, "FormOpen": true, "SelectedMethod": o.Method}
	res, err := s.o.Debug.Send(r.Context(), pathID(r), o)
	switch {
	case errors.Is(err, store.ErrNotFound):
		s.message(w, sess, http.StatusNotFound, "This event no longer exists.")
	case errors.Is(err, debugsend.ErrRefused):
		s.showEvent(w, r, sess, http.StatusBadRequest, "Not sent: "+err.Error()+".", form)
	case err != nil:
		s.fail(w, sess, err)
	default:
		var names []string
		for name := range res.Header {
			names = append(names, name)
		}
		sort.Strings(names)
		var hb strings.Builder
		for _, name := range names {
			for _, v := range res.Header[name] {
				hb.WriteString(name + ": " + v + "\n")
			}
		}
		text, _ := preview(res.Body, int64(len(res.Body)))
		form["Result"] = debugView{Result: res, HeaderText: hb.String(), BodyText: text}
		s.showEvent(w, r, sess, http.StatusOK, "", form)
	}
}
