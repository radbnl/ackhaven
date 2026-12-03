package forward

import (
	"net/url"
	"strings"
)

const maxDecodeRounds = 3

// ValidSubPath checks the raw, not normalised sub-path behind /in/{source}.
// It is rejected when it, or any form it decodes to, contains "..", "//", a
// backslash, a NUL byte or a character outside [A-Za-z0-9._~%@:+,=/-]. The
// decoding is repeated so that double encoding (%252e%252e) cannot slip
// through either.
func ValidSubPath(raw string) bool {
	cur := raw
	for round := 0; ; round++ {
		if !cleanPath(cur) {
			return false
		}
		decoded, err := url.PathUnescape(cur)
		if err != nil {
			// An encoded literal percent is supported. If any valid
			// escape remains, different decoders could interpret this
			// partially malformed path differently.
			if round == 0 {
				return false
			}
			for i := 0; i+2 < len(cur); i++ {
				if cur[i] == '%' {
					if _, err := url.PathUnescape(cur[i : i+3]); err == nil {
						return false
					}
				}
			}
			return true
		}
		if decoded == cur {
			return true
		}
		if round == maxDecodeRounds {
			return false
		}
		cur = decoded
	}
}

func cleanPath(s string) bool {
	if strings.Contains(s, "..") || strings.Contains(s, "//") {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("._~%@:+,=/-", c) >= 0:
		default:
			// Backslash, NUL, spaces and everything outside ASCII end up here.
			return false
		}
	}
	return true
}
