package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
)

const aes256KeyLen = 32

var (
	ErrInvalidKeyLength = errors.New("aes-256-gcm key must be exactly 32 bytes")
	ErrCiphertextShort  = errors.New("ciphertext is shorter than nonce size")
)

// AESCipher encrypts and decrypts sensitive values (such as endpoint HMAC secrets) at rest using AES-256-GCM.
type AESCipher struct {
	aead cipher.AEAD
}

// NewAESCipher builds an AES-256-GCM cipher from a 32-byte key.
func NewAESCipher(key []byte) (*AESCipher, error) {
	if len(key) != aes256KeyLen {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidKeyLength, len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm aead: %w", err)
	}
	return &AESCipher{aead: aead}, nil
}

// NewAESCipherFromHex decodes a 64-character hex string into a 32-byte AES-256-GCM key.
func NewAESCipherFromHex(hexKey string) (*AESCipher, error) {
	key, err := hex.DecodeString(hexKey)
	if err != nil {
		return nil, fmt.Errorf("decode hex master key: %w", err)
	}
	return NewAESCipher(key)
}

// Encrypt seals plaintext with a fresh random nonce prepended to the output.
func (c *AESCipher) Encrypt(plaintext []byte) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}
	return c.aead.Seal(nonce, nonce, plaintext, nil), nil
}

// Decrypt opens ciphertext produced by Encrypt.
func (c *AESCipher) Decrypt(ciphertext []byte) ([]byte, error) {
	nonceSize := c.aead.NonceSize()
	if len(ciphertext) < nonceSize {
		return nil, ErrCiphertextShort
	}
	nonce, payload := ciphertext[:nonceSize], ciphertext[nonceSize:]
	plaintext, err := c.aead.Open(nil, nonce, payload, nil)
	if err != nil {
		return nil, fmt.Errorf("decrypt ciphertext: %w", err)
	}
	return plaintext, nil
}

// HashAPIKey computes a SHA-256 digest of a raw tenant API key for storage.
func HashAPIKey(rawKey string) []byte {
	sum := sha256.Sum256([]byte(rawKey))
	return sum[:]
}

// VerifyAPIKey compares a candidate raw API key against its stored SHA-256 hash in constant time.
func VerifyAPIKey(rawKey string, expectedHash []byte) bool {
	actual := HashAPIKey(rawKey)
	if len(actual) != len(expectedHash) {
		return false
	}
	return subtle.ConstantTimeCompare(actual, expectedHash) == 1
}
