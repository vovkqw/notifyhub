package webhook

import (
	"strings"
	"testing"
)

func TestSignatureKnownVector(t *testing.T) {
	const expected = "v1=654f06c856baf080af3fa272934823257a542d35cf1f88099338f850a60601a4"

	got := Signature([]byte("secret"), "1700000000", []byte(`{"hello":"world"}`))
	if got != expected {
		t.Fatalf("Signature() = %q, want %q", got, expected)
	}
	if !VerifySignature([]byte("secret"), "1700000000", expected, []byte(`{"hello":"world"}`)) {
		t.Fatal("VerifySignature() = false for valid signature")
	}
}

func TestVerifySignatureRejectsTampering(t *testing.T) {
	const (
		timestamp = "1700000000"
		body      = `{"hello":"world"}`
	)
	secret := []byte("secret")
	valid := Signature(secret, timestamp, []byte(body))
	short := valid[:len(valid)-1] + "0"
	if short == valid {
		short = valid[:len(valid)-1] + "1"
	}

	tests := []struct {
		name      string
		secret    []byte
		timestamp string
		signature string
		body      string
		want      bool
	}{
		{name: "valid", secret: secret, timestamp: timestamp, signature: valid, body: body, want: true},
		{name: "tampered body", secret: secret, timestamp: timestamp, signature: valid, body: body + " "},
		{name: "tampered secret", secret: []byte("other"), timestamp: timestamp, signature: valid, body: body},
		{name: "tampered timestamp", secret: secret, timestamp: "1700000001", signature: valid, body: body},
		{name: "tampered signature", secret: secret, timestamp: timestamp, signature: short, body: body},
		{name: "missing prefix", secret: secret, timestamp: timestamp, signature: strings.TrimPrefix(valid, "v1="), body: body},
		{name: "uppercase prefix", secret: secret, timestamp: timestamp, signature: "V1=" + strings.TrimPrefix(valid, "v1="), body: body},
		{name: "empty signature", secret: secret, timestamp: timestamp, signature: "", body: body},
		{name: "extra suffix", secret: secret, timestamp: timestamp, signature: valid + "00", body: body},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := VerifySignature(tt.secret, tt.timestamp, tt.signature, []byte(tt.body))
			if got != tt.want {
				t.Fatalf("VerifySignature() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSignatureEmptyParts(t *testing.T) {
	tests := []struct {
		name      string
		secret    []byte
		timestamp string
		body      []byte
	}{
		{name: "empty secret", secret: nil, timestamp: "1700000000", body: []byte("body")},
		{name: "empty body", secret: []byte("secret"), timestamp: "1700000000", body: nil},
		{name: "empty timestamp", secret: []byte("secret"), timestamp: "", body: []byte("body")},
		{name: "empty all", secret: nil, timestamp: "", body: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			signature := Signature(tc.secret, tc.timestamp, tc.body)
			if !VerifySignature(tc.secret, tc.timestamp, signature, tc.body) {
				t.Fatal("VerifySignature() rejected its own signature")
			}
			if VerifySignature(tc.secret, tc.timestamp+".", signature, tc.body) {
				t.Fatal("VerifySignature() accepted changed timestamp")
			}
		})
	}
}

func TestSignatureLowercaseHex(t *testing.T) {
	signature := Signature([]byte("secret"), "1700000000", []byte("body"))
	hexPart := strings.TrimPrefix(signature, "v1=")
	if hexPart != strings.ToLower(hexPart) {
		t.Fatalf("Signature() hex is not lowercase: %q", hexPart)
	}
	if len(hexPart) != 64 {
		t.Fatalf("Signature() hex length = %d, want 64", len(hexPart))
	}
}
