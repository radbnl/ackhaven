package forward

import (
	"context"
	"testing"
)

func TestV2SignsDeliveryContext(t *testing.T) {
	base := Params{Kind: Deliver, Target: "https://example.test", Method: "POST", Source: "shop", EventID: "order-1", ReceivedAt: 1700000000, Attempt: 1, Secret: []byte("sample-verification-key")}
	req, err := NewRequest(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	const vector = "64060ff9d0c6d62e162cfce528fde65f0cb7a6f9dddb946d066f31785c59530d"
	if got := req.Header.Get("X-Relay-Signature-V2"); got != vector {
		t.Fatal(got)
	}
	for _, change := range []func(*Params){
		func(p *Params) { p.Kind = Debug }, func(p *Params) { p.Kind = Mirror }, func(p *Params) { p.Method = "GET" }, func(p *Params) { p.Source = "other" }, func(p *Params) { p.EventID = "other" }, func(p *Params) { p.Target = "https://other.test" }, func(p *Params) { p.Target = "https://example.test/other?x=1" }, func(p *Params) { p.Body = []byte("other") }, func(p *Params) { p.EventType = "other" },
	} {
		p := base
		change(&p)
		r, err := NewRequest(context.Background(), p)
		if err != nil {
			t.Fatal(err)
		}
		if r.Header.Get("X-Relay-Signature-V2") == vector {
			t.Fatal("changed context retained signature")
		}
	}
}
