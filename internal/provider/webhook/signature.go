package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

const signaturePrefix = "v1="

// Signature вычисляет HMAC-SHA256 от timestamp, точки и тела.
func Signature(secret []byte, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	return signaturePrefix + hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature проверяет подпись с точным префиксом v1=.
func VerifySignature(secret []byte, timestamp, signature string, body []byte) bool {
	if !strings.HasPrefix(signature, signaturePrefix) {
		return false
	}
	expected := Signature(secret, timestamp, body)
	return hmac.Equal([]byte(expected), []byte(signature))
}
