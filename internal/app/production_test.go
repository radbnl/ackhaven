package app_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"relay/internal/store"
)

func stagingIngress(t *testing.T, backend string) *httptest.Server {
	t.Helper()
	target, err := url.Parse(backend)
	if err != nil {
		t.Fatal(err)
	}
	proxy := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(target) }}
	mux := http.NewServeMux()
	mux.Handle("/in/", proxy)
	srv := httptest.NewUnstartedServer(mux)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

type stageResult struct {
	code      int
	id        string
	duplicate bool
	delay     time.Duration
	retry     string
	err       error
}

func stagePost(ingress *httptest.Server, token, id string, body []byte) stageResult {
	start := time.Now()
	result := stageResult{id: id}
	req, err := http.NewRequest(http.MethodPost, ingress.URL+"/in/orders", bytes.NewReader(body))
	if err != nil {
		result.err = err
		return result
	}
	sig := hmac.New(sha256.New, []byte(token))
	sig.Write(body)
	req.Header.Set("X-Sender-Signature", hex.EncodeToString(sig.Sum(nil)))
	req.Header.Set("X-Delivery-ID", id)
	resp, err := ingress.Client().Do(req)
	if err != nil {
		result.err = err
		return result
	}
	defer resp.Body.Close()
	result.code = resp.StatusCode
	result.retry = resp.Header.Get("Retry-After")
	if result.code == http.StatusOK {
		var got ack
		err = json.NewDecoder(resp.Body).Decode(&got)
		if err == nil && (!got.OK || got.EventID != id) {
			err = fmt.Errorf("unexpected acknowledgement for %s", id)
		}
		result.duplicate = got.Duplicate
	} else {
		_, err = io.Copy(io.Discard, resp.Body)
	}
	result.delay = time.Since(start)
	result.err = err
	return result
}

// The signed source is exercised through HTTPS. The source quota is deliberately
// small so a representative outage fits in a fast, reproducible regression test.
func TestSignedBurstSurvivesRestartAndReceiverRetry(t *testing.T) {
	const token = "staging-sender-test-key"
	const n = 48
	receiver := newPortal(t)
	receiver.SetStatus(503, "offline")
	h := start(t, withEnv("DATABASE_ENCRYPTION_KEY", strings.Repeat("a3", 32)), withYAML(fmt.Sprintf(`require_database_encryption: true
require_source_verification: true
max_source_pending_bytes: 131072
max_pending_bytes: 262144
sources:
  - name: orders
    target: %s/fulfil
    methods: [POST]
    id_header: X-Delivery-ID
    verify_type: hmac_sha256
    verify_header: X-Sender-Signature
    verify_encoding: hex
    verify_secret: %s`, receiver.URL(), token)))
	ingress := stagingIngress(t, h.url(""))
	body := bytes.Repeat([]byte("s"), 8<<10)
	if got := stagePost(ingress, "incorrect", "unsigned", body); got.err != nil || got.code != 401 {
		t.Fatalf("invalid signature: %+v", got)
	}
	resp, err := ingress.Client().Get(ingress.URL + "/users")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("admin route accessible through public ingress: %d", resp.StatusCode)
	}

	jobs := make(chan string, n)
	results := make(chan stageResult, n)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for id := range jobs {
				results <- stagePost(ingress, token, id, body)
			}
		})
	}
	for i := range n {
		jobs <- fmt.Sprintf("order-%03d", i)
	}
	close(jobs)
	wg.Wait()
	close(results)
	var accepted, held []string
	var delays []time.Duration
	for r := range results {
		if r.err != nil {
			t.Fatal(r.err)
		}
		switch r.code {
		case 200:
			if r.duplicate {
				t.Fatal("first submission incorrectly marked duplicate")
			}
			accepted = append(accepted, r.id)
			delays = append(delays, r.delay)
		case 429:
			if r.retry == "" {
				t.Fatal("missing Retry-After at quota")
			}
			held = append(held, r.id)
		default:
			t.Fatalf("unexpected intake response: %+v", r)
		}
	}
	if len(accepted) == 0 || len(held) == 0 || len(h.events("orders")) != len(accepted) {
		t.Fatalf("accepted=%d held=%d", len(accepted), len(held))
	}
	sort.Slice(delays, func(i, j int) bool { return delays[i] < delays[j] })
	ingress.Close()
	h.restart()
	if len(h.events("orders")) != len(accepted) {
		t.Fatal("accepted rows did not survive restart")
	}
	ingress = stagingIngress(t, h.url(""))
	ledger := make(map[string]int)
	var mu sync.Mutex
	var uncertainID string
	receiver.Respond(func(_ int, r recorded) reply {
		id := r.Header.Get("X-Relay-Event-Id")
		if r.Method != "POST" || r.URI != "/fulfil" || r.Header.Get("X-Relay-Source") != "orders" || r.Header.Get("X-Relay-Mode") != "delivery" || !bytes.Equal(r.Body, body) || !validStagingSignature(r) {
			return reply{Status: 401}
		}
		mu.Lock()
		defer mu.Unlock()
		ledger[id]++ // Attempts per idempotency key. A key has one business effect.
		if uncertainID == "" {
			uncertainID = id
			return reply{Status: 503, Body: "commit succeeded; sender must retry"}
		}
		return reply{Status: 204}
	})
	h.clock.Advance(61 * time.Second)
	eventually(t, "receiver records its uncertain result", func() bool { mu.Lock(); defer mu.Unlock(); return uncertainID != "" })
	mu.Lock()
	retried := uncertainID
	mu.Unlock()
	eventually(t, "the retry is stored", func() bool {
		row := h.event("orders", retried)
		return strings.Contains(row.LastError, "commit succeeded")
	})
	retryAt := h.event("orders", retried).NextAttemptAt
	h.clock.Advance(time.Unix(retryAt, 0).Sub(h.clock.Now()) + time.Second)
	for _, id := range accepted {
		h.waitStatus("orders", id, store.StatusDelivered)
	}
	for _, id := range held {
		r := stagePost(ingress, token, id, body)
		if r.err != nil || r.code != 200 || r.duplicate {
			t.Fatalf("retry of withheld event: %+v", r)
		}
		h.waitStatus("orders", id, store.StatusDelivered)
	}
	if r := stagePost(ingress, token, retried, body); r.err != nil || !r.duplicate {
		t.Fatalf("duplicate acknowledgement: %+v", r)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ledger) != n || ledger[retried] != 2 {
		t.Fatalf("receiver saw %d unique IDs; uncertain ID received %d times", len(ledger), ledger[retried])
	}
	for id, count := range ledger {
		if id != retried && count != 1 {
			t.Fatalf("%s received %d times", id, count)
		}
	}
	t.Logf("%d signed events (8 KiB), 8 clients, %d accepted during outage, %d deferred, accepted p95 %s, %d distinct IDs delivered", n, len(accepted), len(held), delays[(95*len(delays)+99)/100-1], len(ledger))
}

// Validate the v2 envelope independently with the receiver's view of the wire.
func validStagingSignature(r recorded) bool {
	h := r.Header
	bodyHash := sha256.Sum256(r.Body)
	mac := hmac.New(sha256.New, []byte(testSecret))
	for _, f := range []string{"hooks-v2", h.Get("X-Relay-Mode"), h.Get("X-Relay-Source"), h.Get("X-Relay-Event-Id"), r.Method, strings.ToLower(r.Host), r.URI, h.Get("X-Relay-Received-At"), h.Get("X-Relay-Attempt"), h.Get("X-Relay-Event-Type"), h.Get("X-Relay-Client-Ip"), hex.EncodeToString(bodyHash[:])} {
		length := uint32(len(f))
		mac.Write([]byte{byte(length >> 24), byte(length >> 16), byte(length >> 8), byte(length)})
		io.WriteString(mac, f)
	}
	given, err := hex.DecodeString(h.Get("X-Relay-Signature-V2"))
	return err == nil && hmac.Equal(given, mac.Sum(nil))
}
