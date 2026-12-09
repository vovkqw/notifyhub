// Package secretbox шифрует и расшифровывает данные алгоритмом AES-256-GCM.
package secretbox

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
)

const (
	// KeySize задаёт длину ключа AES-256 в байтах.
	KeySize = 32
	// NonceSize задаёт длину nonce GCM в байтах.
	NonceSize = 12
)

var (
	// ErrDecrypt означает, что данные не прошли проверку подлинности
	// или расшифровать их не удалось.
	ErrDecrypt = errors.New("decrypt")
	// ErrInvalidKey означает, что длина ключа не равна KeySize.
	ErrInvalidKey = errors.New("invalid key")
)

// Seal шифрует plaintext ключом key с дополнительными данными aad.
// Для каждого вызова создаётся новый случайный nonce, поэтому один ключ
// можно безопасно использовать многократно.
func Seal(key, plaintext, aad []byte) (nonce, ciphertext []byte, err error) {
	if len(key) != KeySize {
		return nil, nil, fmt.Errorf("secretbox: %w: got %d bytes, want %d", ErrInvalidKey, len(key), KeySize)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, fmt.Errorf("secretbox: aes: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, fmt.Errorf("secretbox: gcm: %w", err)
	}

	nonce = make([]byte, NonceSize)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, fmt.Errorf("secretbox: nonce: %w", err)
	}

	return nonce, gcm.Seal(nil, nonce, plaintext, aad), nil
}

// Open расшифровывает ciphertext ключом key и проверяет тег GCM.
// Любая ошибка проверки подлинности или расшифровки оборачивает ErrDecrypt,
// поэтому неаутентифицированный открытый текст никогда не возвращается.
func Open(key, nonce, ciphertext, aad []byte) ([]byte, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("secretbox: %w: got %d bytes, want %d", ErrInvalidKey, len(key), KeySize)
	}
	if len(nonce) != NonceSize {
		return nil, fmt.Errorf("secretbox: %w: nonce length %d, want %d", ErrDecrypt, len(nonce), NonceSize)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("secretbox: %w: aes: %v", ErrDecrypt, err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("secretbox: %w: gcm: %v", ErrDecrypt, err)
	}

	// gcm.Open сам вернул бы ошибку для слишком короткого ciphertext,
	// но явная проверка делает контракт пакета понятнее.
	if len(ciphertext) < gcm.Overhead() {
		return nil, fmt.Errorf("secretbox: %w: ciphertext length %d, want at least %d", ErrDecrypt, len(ciphertext), gcm.Overhead())
	}

	plaintext, err := gcm.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, fmt.Errorf("secretbox: %w", ErrDecrypt)
	}

	return plaintext, nil
}
