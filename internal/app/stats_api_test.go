package app_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"relay/internal/source"
	"relay/internal/store"
)

func TestStatsAPIAccess(t *testing.T) {
	const token = "test-stats-only-credential"
	for _, tc := range []struct {
		setToken, auth, method, path string
		want                         int
	}{
		{"", "Bearer " + token, "GET", "/api/stats", 404},
		{token, "", "GET", "/api/stats", 401},
		{token, "Bearer wrong", "GET", "/api/stats", 401},
		{token, "", "GET", "/api/stats?token=" + token, 401},
		{token, "Bearer " + token, "POST", "/api/stats", 405},
		{token, "Bearer " + token, "GET", "/api/stats?days=2", 400},
		{token, "Bearer " + token, "GET", "/events", 303},
		{token, "Bearer " + token, "GET", "/api/stats?days=30", 200},
	} {
		t.Run(tc.method+tc.path+fmt.Sprint(tc.want), func(t *testing.T) {
			h := start(t, withAdmin(), withEnv("STATS_API_TOKEN", tc.setToken))
			a := h.admin()
			req, _ := http.NewRequest(tc.method, a.url(tc.path), nil)
			req.Header.Set("Authorization", tc.auth)
			resp, _ := a.do(req)
			if resp.StatusCode != tc.want {
				t.Fatalf("got %d, want %d", resp.StatusCode, tc.want)
			}
			if tc.want == 401 && resp.Header.Get("WWW-Authenticate") == "" {
				t.Fatal("missing bearer challenge")
			}
			if tc.want == 200 {
				if resp, _ := h.send("GET", "/api/stats", req.Header, nil); resp.StatusCode != 404 {
					t.Fatalf("public API returned %d", resp.StatusCode)
				}
			}
		})
	}
}

func TestAcknowledgementAffectsStatsAndReplay(t *testing.T) {
	const token = "stats-api-test-secret"
	const slug = "secret-orders-intake"
	p := newPortal(t)
	p.SetStatus(422, "private rejection message")
	h := start(t, withAdmin(), withEnv("STATS_API_TOKEN", token))
	h.addSource(source.Input{Name: slug, Target: p.URL()})
	ev := h.post("/in/"+slug, nil, []byte("private order body"))
	row := h.waitStatus(slug, ev.EventID, store.StatusRejected)
	a := h.loggedIn()
	path := fmt.Sprintf("/events/%d", row.ID)
	readStats := func(want int) {
		t.Helper()
		req, _ := http.NewRequest("GET", a.url("/api/stats"), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, body := a.do(req)
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "application/json" || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatal("invalid stats API response", resp.StatusCode)
		}
		for _, private := range []string{token, slug, p.URL(), ev.EventID, "private order body", "private rejection message"} {
			if strings.Contains(body, private) {
				t.Fatal("API included private data")
			}
		}
		var snapshot struct {
			Days    int
			Version string
			Totals  struct{ Received, Rejected int }
			Daily   []struct {
				Date               string
				Received, Rejected int
			}
			Queue map[string]int
		}
		if err := json.Unmarshal([]byte(body), &snapshot); err != nil {
			t.Fatal(err)
		}
		if snapshot.Days != 7 || snapshot.Version == "" || snapshot.Totals.Received != want || snapshot.Totals.Rejected != want || len(snapshot.Daily) != 7 || snapshot.Daily[0].Received != want || snapshot.Daily[0].Date != h.clock.Now().Format("2006-01-02") || snapshot.Queue["global_slot_limit"] != 8 {
			t.Fatalf("unexpected snapshot: %s", body)
		}
		req.URL.RawQuery = "days=1"
		_, hourlyBody := a.do(req)
		var today struct{ Hourly []struct{ Rejected int } }
		if err := json.Unmarshal([]byte(hourlyBody), &today); err != nil || today.Hourly == nil || len(today.Hourly) != want || (want == 1 && today.Hourly[0].Rejected != 1) {
			t.Fatalf("unexpected hourly stats: %s", hourlyBody)
		}
		_, stats := a.get("/stats")
		requirePageText(t, stats, fmt.Sprintf("<dt>Delivery records</dt><dd>%d</dd>", want), fmt.Sprintf("<dt>Rejected</dt><dd>%d</dd>", want))
		if strings.Contains(stats, "Review rejections") != (want == 1) || strings.Contains(stats, ">on time</span>") {
			t.Fatal("rejection-only statistics show the wrong action or timing state")
		}
		_, dashboard := a.get("/")
		if strings.Contains(dashboard, "Rejected today: 1.") != (want == 1) {
			t.Fatal("dashboard rejection mismatch")
		}
	}
	readStats(1)
	listQuery := "source=" + slug + "&status=rejected"
	listPath := "/events?" + listQuery
	_, results := a.get(listPath)
	requirePageText(t, results, `action="`+path+`/acknowledge"`, `name="list_query" value="source=`+slug+`&amp;status=rejected"`, "Acknowledge rejection")
	for _, action := range []struct {
		form url.Values
		want int
	}{{url.Values{"list_query": {listQuery}}, 0}, {nil, 0}, {url.Values{"list_query": {listQuery}, "undo": {"1"}}, 1}, {nil, 0}} {
		resp, _ := a.post(path+"/acknowledge", action.form)
		back := path
		if action.form.Has("list_query") {
			back = fmt.Sprintf("%s#webhook-%d", listPath, row.ReceiptID)
		}
		if resp.StatusCode != 303 || resp.Header.Get("Location") != back {
			t.Fatalf("unexpected acknowledgement redirect: %d %q", resp.StatusCode, resp.Header.Get("Location"))
		}
		readStats(action.want)
		_, results = a.get(listPath)
		requirePageText(t, results, "Matching webhooks</span><strong>1</strong>", fmt.Sprintf("<small>%d acknowledged</small>", 1-action.want))
		if strings.Contains(results, "Undo acknowledgement") != (action.want == 0) {
			t.Fatal("rejected list does not reflect acknowledgement")
		}
	}
	if h.auditActions()["rejection acknowledged"] != 2 {
		t.Fatal("duplicate acknowledgement audit entry")
	}
	_, body := a.get(path)
	requirePageText(t, body, "Undo acknowledgement", "private order body")
	_, body = a.get(fmt.Sprintf("/events/webhook/%d", row.ReceiptID))
	requirePageText(t, body, "Acknowledged", "1 rejected")
	p.SetStatus(200, "ok")
	resp, _ := a.post(path+"/replay", url.Values{"confirm": {"1"}})
	if resp.StatusCode != 303 {
		t.Fatal(resp.StatusCode)
	}
	if row = h.waitStatus(slug, ev.EventID, store.StatusDelivered); row.AcknowledgedAt != 0 {
		t.Fatal("replay retained acknowledgement")
	}
	_, body = a.get("/stats")
	requirePageText(t, body, "<dt>Delivery records</dt><dd>1</dd>", "<dt>Successful</dt><dd>100.0%</dd>")
}
