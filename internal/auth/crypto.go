package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
)

// SecretBox provides authenticated AES-256-GCM encryption for server-side grants.
type SecretBox struct {
	aead cipher.AEAD
}

// NewSecretBox derives a 256-bit AES-GCM key from secret.
func NewSecretBox(secret string) (SecretBox, error) {
	if len(secret) == 0 {
		return SecretBox{}, errors.New("encryption secret is required")
	}
	key := sha256.Sum256([]byte(secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return SecretBox{}, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return SecretBox{}, err
	}
	return SecretBox{aead: aead}, nil
}

// Seal encrypts plaintext into nonce || ciphertext.
func (b SecretBox) Seal(plaintext []byte) ([]byte, error) {
	if b.aead == nil {
		return nil, errors.New("secret box is not initialized")
	}
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return b.aead.Seal(nonce, nonce, plaintext, nil), nil
}

// Open decrypts ciphertext produced by Seal.
func (b SecretBox) Open(ciphertext []byte) ([]byte, error) {
	if b.aead == nil {
		return nil, errors.New("secret box is not initialized")
	}
	ns := b.aead.NonceSize()
	if len(ciphertext) < ns {
		return nil, errors.New("ciphertext too short")
	}
	return b.aead.Open(nil, ciphertext[:ns], ciphertext[ns:], nil)
}

// RandomToken returns n cryptographically random bytes encoded as base64url.
func RandomToken(n int) (string, error) {
	if n <= 0 {
		n = 32
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// PKCEChallenge computes the S256 code challenge for verifier.
func PKCEChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func fmtErr(msg string, err error) error {
	return fmt.Errorf("%s: %w", msg, err)
}
