package admin

import (
	"strings"

	"relay/internal/source"
)

// curlExample builds a ready-to-run example that imitates the sender of
// this source. Secrets are never filled in: they are shell variables.
func curlExample(src *source.Source, url string) string {
	method := "POST"
	if !src.Allows("POST") {
		for _, candidate := range source.KnownMethods {
			if src.Allows(candidate) {
				method = candidate
				break
			}
		}
	}
	var b strings.Builder
	body := method != "GET" && method != "HEAD"
	if body {
		b.WriteString("BODY='{\"example\": true}'\n")
	}
	if !body && src.VerifyType == source.VerifyHMAC {
		b.WriteString("BODY=''\n")
	}
	switch src.VerifyType {
	case source.VerifyHMAC:
		b.WriteString("SECRET='replace-with-sender-secret'\n")
		if src.VerifyEncoding == "hex" {
			b.WriteString("SIG=$(printf '%s' \"$BODY\" | openssl dgst -sha256 -hmac \"$SECRET\" | sed 's/^.* //')\n")
		} else {
			b.WriteString("SIG=$(printf '%s' \"$BODY\" | openssl dgst -sha256 -hmac \"$SECRET\" -binary | base64)\n")
		}
	case source.VerifyToken:
		b.WriteString("TOKEN='replace-with-token'\n")
	}
	if b.Len() > 0 {
		b.WriteString("\n")
	}
	b.WriteString("curl -i -X " + method + " " + shellQuote(url))
	if body {
		b.WriteString(" \\\n  -H 'Content-Type: application/json'")
	}
	if src.IDHeader != "" {
		b.WriteString(" \\\n  -H " + shellQuote(src.IDHeader+": example-001"))
	}
	switch src.VerifyType {
	case source.VerifyHMAC:
		b.WriteString(" \\\n  -H " + shellQuote(src.VerifyHeader+": "+src.VerifyPrefix) + "\"$SIG\"")
	case source.VerifyToken:
		b.WriteString(" \\\n  -H " + shellQuote(src.VerifyHeader+": "+src.VerifyPrefix) + "\"$TOKEN\"")
	}
	if body {
		b.WriteString(" \\\n  --data-binary \"$BODY\"")
	}
	return b.String()
}

// shellQuote renders one literal POSIX shell argument.
func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}
