package forward

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"net/http"
	"strings"
)

// Each field is prefixed by its byte count in network order. The receiver
// verifies the actual method, authority and request-target before parsing JSON.
func signatureV2(req *http.Request, body, secret []byte) string {
	mac := hmac.New(sha256.New, secret)
	bodyHash := sha256.Sum256(body)
	fields := []string{
		"hooks-v2", req.Header.Get("X-Relay-Mode"), req.Header.Get("X-Relay-Source"),
		req.Header.Get("X-Relay-Event-Id"), req.Method, strings.ToLower(req.URL.Host),
		req.URL.RequestURI(), req.Header.Get("X-Relay-Received-At"), req.Header.Get("X-Relay-Attempt"),
		req.Header.Get("X-Relay-Event-Type"), req.Header.Get("X-Relay-Client-Ip"), hex.EncodeToString(bodyHash[:]),
	}
	for _, field := range fields {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(field)))
		mac.Write(size[:])
		mac.Write([]byte(field))
	}
	return hex.EncodeToString(mac.Sum(nil))
}
