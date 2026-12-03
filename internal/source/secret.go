package source

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
)

const (
	sealPrefix = "v1:"
	hkdfInfo   = "relay verify_secret v1"
)

// Box encrypts verify secrets with AES-256-GCM under a key derived from
// RELAY_SECRET via HKDF-SHA256.
type Box struct{ aead cipher.AEAD }

func NewBox(relaySecret string) (*Box, error) {
	key, err := hkdf.Key(sha256.New, []byte(relaySecret), nil, hkdfInfo, 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Box{aead: aead}, nil
}

// Seal returns "v1:" + base64(nonce || ciphertext).
func (b *Box) Seal(plain string) (string, error) {
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	sealed := b.aead.Seal(nonce, nonce, []byte(plain), []byte(hkdfInfo))
	return sealPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

func (b *Box) Open(sealed string) ([]byte, error) {
	if !strings.HasPrefix(sealed, sealPrefix) {
		return nil, errors.New("unrecognized encrypted secret format")
	}
	raw, err := base64.StdEncoding.DecodeString(sealed[len(sealPrefix):])
	if err != nil || len(raw) < b.aead.NonceSize() {
		return nil, errors.New("the encrypted secret is corrupted")
	}
	n := b.aead.NonceSize()
	plain, err := b.aead.Open(nil, raw[:n], raw[n:], []byte(hkdfInfo))
	if err != nil {
		return nil, errors.New("cannot decrypt the secret (has RELAY_SECRET changed?)")
	}
	return plain, nil
}
