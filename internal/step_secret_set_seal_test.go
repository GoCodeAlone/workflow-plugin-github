package internal

import (
	"bytes"
	"crypto/rand"
	"testing"

	"golang.org/x/crypto/nacl/box"
)

func TestRepositorySecretSealedBoxInteroperability(t *testing.T) {
	publicKey, privateKey, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherPublic, otherPrivate, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	plaintext := []byte("synthetic-secret-for-local-interoperability-only")
	first, err := sealWithPublicKey(*publicKey, plaintext)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != box.AnonymousOverhead+len(plaintext) {
		t.Fatal("anonymous box has unexpected length")
	}
	decoded, ok := box.OpenAnonymous(nil, first, publicKey, privateKey)
	if !ok || !bytes.Equal(decoded, plaintext) {
		t.Fatal("actual recipient could not open the produced anonymous box")
	}
	second, err := sealWithPublicKey(*publicKey, plaintext)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(first, second) {
		t.Fatal("two anonymous boxes reused the same ephemeral ciphertext")
	}
	if decoded, ok := box.OpenAnonymous(nil, second, publicKey, privateKey); !ok || !bytes.Equal(decoded, plaintext) {
		t.Fatal("second anonymous box did not round-trip")
	}
	if _, ok := box.OpenAnonymous(nil, first, otherPublic, otherPrivate); ok {
		t.Fatal("unrelated recipient opened the anonymous box")
	}
	tampered := append([]byte(nil), first...)
	tampered[len(tampered)-1] ^= 1
	if _, ok := box.OpenAnonymous(nil, tampered, publicKey, privateKey); ok {
		t.Fatal("modified box authenticated")
	}
}

func TestRepositorySecretRejectsLowOrderPublicKey(t *testing.T) {
	var key [32]byte
	if _, err := sealWithPublicKey(key, []byte("synthetic")); err == nil {
		t.Fatal("low-order recipient key accepted")
	}
}
