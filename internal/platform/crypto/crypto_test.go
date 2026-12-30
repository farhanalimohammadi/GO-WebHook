package crypto_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/crypto"
)

func TestAESCipherRoundTripAndTamperDetection(t *testing.T) {
	t.Parallel()

	const hexKey = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
	c, err := crypto.NewAESCipherFromHex(hexKey)
	if err != nil {
		t.Fatalf("NewAESCipherFromHex failed: %v", err)
	}

	plain := []byte("whsec_live_super_secret_signing_key")
	ct1, err := c.Encrypt(plain)
	if err != nil {
		t.Fatalf("Encrypt #1 failed: %v", err)
	}
	ct2, err := c.Encrypt(plain)
	if err != nil {
		t.Fatalf("Encrypt #2 failed: %v", err)
	}
	if bytes.Equal(ct1, ct2) {
		t.Fatal("expected unique random nonce for every encryption")
	}

	got, err := c.Decrypt(ct1)
	if err != nil {
		t.Fatalf("Decrypt failed: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("plaintext mismatch: want %q, got %q", plain, got)
	}

	// Tamper with ciphertext -> must fail authentication.
	ct1[len(ct1)-1] ^= 0xff
	if _, err := c.Decrypt(ct1); err == nil {
		t.Fatal("expected error decrypting tampered ciphertext")
	}
}

func TestAESCipherRejectsInvalidKeyLength(t *testing.T) {
	t.Parallel()

	_, err := crypto.NewAESCipher([]byte("too-short"))
	if !errors.Is(err, crypto.ErrInvalidKeyLength) {
		t.Fatalf("expected ErrInvalidKeyLength, got %v", err)
	}
}

func TestAPIKeyHashAndVerify(t *testing.T) {
	t.Parallel()

	raw := "whk_live_a1b2c3d4_secretpayload123456"
	hash := crypto.HashAPIKey(raw)

	if !crypto.VerifyAPIKey(raw, hash) {
		t.Fatal("expected valid API key to verify")
	}
	if crypto.VerifyAPIKey(raw+"x", hash) {
		t.Fatal("expected wrong API key to fail verification")
	}
}
