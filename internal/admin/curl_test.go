package admin

import (
	"relay/internal/source"
	"relay/internal/store"
	"strings"
	"testing"
)

func TestCurlExampleQuotesConfiguredText(t *testing.T) {
	src := &source.Source{Source: store.Source{Methods: []string{"POST"}, VerifyType: source.VerifyToken, VerifyHeader: "X-Token", VerifyPrefix: "reader's ", IDHeader: "X-Client'ID"}}
	out := curlExample(src, "https://relay.example/in/demo")
	for _, part := range []string{shellQuote("X-Client'ID: example-001"), shellQuote("X-Token: reader's ") + "\"$TOKEN\"", "'https://relay.example/in/demo'"} {
		if !strings.Contains(out, part) {
			t.Fatal("literal field missing")
		}
	}
	if got := shellQuote("reader's"); got != "'reader'\"'\"'s'" {
		t.Fatal(got)
	}
}
