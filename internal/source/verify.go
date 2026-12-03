package source

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"strings"
)

type VerifyResult int

const (
	VerifyOK VerifyResult = iota
	VerifyFailed
	// VerifyUnavailable: verify is configured but the relay has no usable
	// secret. That is the relay's own fault, so the sender must retry later.
	VerifyUnavailable
)

// IsTokenHeader identifies the credential that must stay out of event metadata.
func (s *Source) IsTokenHeader(name string) bool {
	return name != "" && s.VerifyType == VerifyToken && strings.EqualFold(name, s.VerifyHeader)
}

func needsVerificationSecret(verifyType string) bool {
	return verifyType != "" && verifyType != VerifyNone
}

// Verify checks the sender’s signature or token in constant time.
func (s *Source) Verify(h http.Header, body []byte) VerifyResult {
	if !needsVerificationSecret(s.VerifyType) {
		return VerifyOK
	}
	if !s.secretOK {
		return VerifyUnavailable
	}
	got := h.Get(s.VerifyHeader)
	if s.VerifyPrefix != "" {
		if !strings.HasPrefix(got, s.VerifyPrefix) {
			return VerifyFailed
		}
		got = got[len(s.VerifyPrefix):]
	}
	got = strings.TrimSpace(got)
	if got == "" {
		return VerifyFailed
	}
	switch s.VerifyType {
	case VerifyToken:
		if subtle.ConstantTimeCompare([]byte(got), s.secret) == 1 {
			return VerifyOK
		}
	case VerifyHMAC:
		mac := hmac.New(sha256.New, s.secret)
		mac.Write(body)
		var sig []byte
		var err error
		if s.VerifyEncoding == "hex" {
			sig, err = hex.DecodeString(got)
		} else {
			sig, err = decodeBase64(got)
		}
		if err == nil && hmac.Equal(sig, mac.Sum(nil)) {
			return VerifyOK
		}
	}
	return VerifyFailed
}

func decodeBase64(s string) ([]byte, error) {
	var b []byte
	var err error
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err = enc.DecodeString(s); err == nil {
			return b, nil
		}
	}
	return nil, err
}
