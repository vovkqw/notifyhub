package secretbox

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"testing"
)

const testTagSize = 16

func testKey(t *testing.T, fill byte) []byte {
	t.Helper()

	return bytes.Repeat([]byte{fill}, KeySize)
}

func mustSeal(t *testing.T, key, plaintext, aad []byte) (nonce, ciphertext []byte) {
	t.Helper()

	nonce, ciphertext, err := Seal(key, plaintext, aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if len(nonce) != NonceSize {
		t.Fatalf("Seal: nonce length = %d, want %d", len(nonce), NonceSize)
	}
	if len(ciphertext) < testTagSize {
		t.Fatalf("Seal: ciphertext length = %d, want at least %d", len(ciphertext), testTagSize)
	}

	return nonce, ciphertext
}

func TestSealOpenRoundtrip(t *testing.T) {
	key := testKey(t, 0x2a)

	tests := []struct {
		name      string
		plaintext []byte
		aad       []byte
	}{
		{
			name:      "with aad",
			plaintext: []byte("payload for notifyhub"),
			aad:       []byte("notification-id-42"),
		},
		{
			name:      "without aad",
			plaintext: []byte("payload without aad"),
		},
		{
			name:      "empty plaintext",
			plaintext: nil,
			aad:       []byte("empty payload"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nonce, ciphertext := mustSeal(t, key, tt.plaintext, tt.aad)

			plaintext, err := Open(key, nonce, ciphertext, tt.aad)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if !bytes.Equal(plaintext, tt.plaintext) {
				t.Fatalf("Open: plaintext = %q, want %q", plaintext, tt.plaintext)
			}
		})
	}
}

func TestSealUsesUniqueNonceAndCiphertext(t *testing.T) {
	key := testKey(t, 0x11)
	plaintext := []byte("same plaintext")
	aad := []byte("same aad")

	nonce1, ciphertext1 := mustSeal(t, key, plaintext, aad)
	nonce2, ciphertext2 := mustSeal(t, key, plaintext, aad)

	if bytes.Equal(nonce1, nonce2) {
		t.Fatalf("nonce repeated: %x", nonce1)
	}
	if bytes.Equal(ciphertext1, ciphertext2) {
		t.Fatalf("ciphertext repeated: %x", ciphertext1)
	}
}

func TestOpenRejectsWrongKey(t *testing.T) {
	key := testKey(t, 0x22)
	wrongKey := testKey(t, 0x23)

	nonce, ciphertext := mustSeal(t, key, []byte("secret"), []byte("aad"))

	plaintext, err := Open(wrongKey, nonce, ciphertext, []byte("aad"))
	if !errors.Is(err, ErrDecrypt) {
		t.Fatalf("Open error = %v, want ErrDecrypt", err)
	}
	if plaintext != nil {
		t.Fatalf("Open returned plaintext for wrong key: %q", plaintext)
	}
}

func TestOpenRejectsCorruptedCiphertext(t *testing.T) {
	key := testKey(t, 0x33)
	aad := []byte("aad")

	nonce, ciphertext := mustSeal(t, key, []byte("secret payload"), aad)

	for i := range ciphertext {
		corrupted := bytes.Clone(ciphertext)
		corrupted[i] ^= 0xff

		plaintext, err := Open(key, nonce, corrupted, aad)
		if !errors.Is(err, ErrDecrypt) {
			t.Fatalf("Open with corrupted byte %d error = %v, want ErrDecrypt", i, err)
		}
		if plaintext != nil {
			t.Fatalf("Open with corrupted byte %d returned plaintext: %q", i, plaintext)
		}
	}
}

func TestOpenRejectsCorruptedNonce(t *testing.T) {
	key := testKey(t, 0x44)
	aad := []byte("aad")

	nonce, ciphertext := mustSeal(t, key, []byte("secret payload"), aad)

	for i := range nonce {
		corrupted := bytes.Clone(nonce)
		corrupted[i] ^= 0xff

		plaintext, err := Open(key, corrupted, ciphertext, aad)
		if !errors.Is(err, ErrDecrypt) {
			t.Fatalf("Open with corrupted nonce byte %d error = %v, want ErrDecrypt", i, err)
		}
		if plaintext != nil {
			t.Fatalf("Open with corrupted nonce byte %d returned plaintext: %q", i, plaintext)
		}
	}
}

func TestOpenRejectsWrongAAD(t *testing.T) {
	key := testKey(t, 0x55)

	nonce, ciphertext := mustSeal(t, key, []byte("secret payload"), []byte("right aad"))

	plaintext, err := Open(key, nonce, ciphertext, []byte("wrong aad"))
	if !errors.Is(err, ErrDecrypt) {
		t.Fatalf("Open error = %v, want ErrDecrypt", err)
	}
	if plaintext != nil {
		t.Fatalf("Open returned plaintext for wrong aad: %q", plaintext)
	}
}

func TestOpenRejectsWrongNonceLength(t *testing.T) {
	key := testKey(t, 0x66)
	aad := []byte("aad")

	nonce, ciphertext := mustSeal(t, key, []byte("secret payload"), aad)

	for _, size := range []int{0, 1, NonceSize - 1, NonceSize + 1, 2 * NonceSize} {
		badNonce := make([]byte, size)
		copy(badNonce, nonce)

		plaintext, err := Open(key, badNonce, ciphertext, aad)
		if !errors.Is(err, ErrDecrypt) {
			t.Fatalf("Open with nonce length %d error = %v, want ErrDecrypt", size, err)
		}
		if plaintext != nil {
			t.Fatalf("Open with nonce length %d returned plaintext: %q", size, plaintext)
		}
	}
}

func TestOpenRejectsShortCiphertext(t *testing.T) {
	key := testKey(t, 0x77)
	nonce := make([]byte, NonceSize)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatalf("rand: %v", err)
	}

	for _, size := range []int{0, 1, testTagSize - 1} {
		plaintext, err := Open(key, nonce, make([]byte, size), nil)
		if !errors.Is(err, ErrDecrypt) {
			t.Fatalf("Open with ciphertext length %d error = %v, want ErrDecrypt", size, err)
		}
		if plaintext != nil {
			t.Fatalf("Open with ciphertext length %d returned plaintext: %q", size, plaintext)
		}
	}
}

func TestKeyLengthValidation(t *testing.T) {
	key := testKey(t, 0x88)
	nonce, ciphertext := mustSeal(t, key, []byte("secret"), nil)

	for _, size := range []int{0, 1, KeySize - 1, KeySize + 1, 2 * KeySize} {
		badKey := make([]byte, size)

		t.Run(fmt.Sprintf("seal key length %d", size), func(t *testing.T) {
			_, _, err := Seal(badKey, []byte("secret"), nil)
			if !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("Seal with key length %d error = %v, want ErrInvalidKey", size, err)
			}
		})

		t.Run(fmt.Sprintf("open key length %d", size), func(t *testing.T) {
			plaintext, err := Open(badKey, nonce, ciphertext, nil)
			if !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("Open with key length %d error = %v, want ErrInvalidKey", size, err)
			}
			if plaintext != nil {
				t.Fatalf("Open with key length %d returned plaintext: %q", size, plaintext)
			}
		})
	}
}
