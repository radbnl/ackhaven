package public

import "testing"

func TestValidSubPath(t *testing.T) {
	valid := []string{
		"",
		"/",
		"/orders/created",
		"/v1.0/order_7~a@b:c+d,e=f",
		"/a%2Fb",      // an encoded slash stays one segment for the target
		"/100%25",     // a literal percent sign
		"/%41%42",     // encoded letters
		"/a.b/c-d_e/", // single dots and a trailing slash
	}
	for _, p := range valid {
		if !ValidSubPath(p) {
			t.Errorf("valid path %q refused", p)
		}
	}
	invalid := []string{
		"/..", "/../x", "/a/../b", "/a..b",
		"/%2e%2e/x", "/%2E%2E/x", "/.%2e/x", "/%2e./x",
		"/%252e%252e/x", "/%25252e%25252e/x",
		"//", "/a//b", "/a%2f%2fb", "/a/%2fb",
		`/a\b`, "/a%5cb", "/a%5Cb", "/a%255cb",
		"/a%00b", "/a\x00b",
		"/a b", "/a%20b", "/a?b", "/a%3fb", "/a#b", "/a%23b", "/a;b", "/a&b", "/a*b", "/a!b",
		"/café", "/caf%C3%A9", "/a%0d%0ab",
		"/a%zz",
	}
	for _, p := range invalid {
		if ValidSubPath(p) {
			t.Errorf("invalid path %q accepted", p)
		}
	}
}
