package public

import (
	"net/http/httptest"
	"relay/internal/source"
	"relay/internal/store"
	"testing"
	"time"
)

func TestTokenHeaderNeverBecomesEventMetadata(t *testing.T) {
	in := source.Input{Target: "https://example.test", VerifyType: source.VerifyToken, VerifyHeader: "X-Token", VerifySecret: "sample", IDHeader: "x-token", EventField: "header:X-TOKEN"}
	errs := source.Check(in, time.Now())
	if errs["event_field"] == "" || errs["id_header"] == "" {
		t.Fatal(errs)
	}
	legacy := &source.Source{Source: store.Source{VerifyType: in.VerifyType, VerifyHeader: in.VerifyHeader, IDHeader: in.IDHeader, EventField: in.EventField}}
	r := httptest.NewRequest("POST", "/in/demo", nil)
	r.Header.Set("X-Token", "sample")
	r.Header.Set("Cookie", "relay_session=sample; provider=ok; relay_login=sample")
	headers := storedHeaders(r, legacy)
	if id := eventID(r, legacy); len(id) != 32 || legacy.EventType(r.Header, nil) != "" || headers["x-token"] != "" || headers["cookie"] != "provider=ok" {
		t.Fatal("credentials crossed the metadata boundary")
	}
}
