package openclaw

import (
	"crypto/ed25519"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"
)

// Сценарий 1: BuildAuthPayloadV3 — точная строка по эталону.
func TestBuildAuthPayloadV3ExactString(t *testing.T) {
	p := PayloadParams{
		DeviceID:     "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		ClientID:     "gateway-client",
		ClientMode:   "backend",
		Role:         "operator",
		Scopes:       []string{"operator.read", "operator.write"},
		SignedAtMs:   1734199200123,
		Token:        "",
		Nonce:        "nonce-42",
		Platform:     "windows",
		DeviceFamily: "windows",
	}
	got := BuildAuthPayloadV3(p)
	want := "v3|0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef|gateway-client|backend|operator|operator.read,operator.write|1734199200123||nonce-42|windows|windows"
	if got != want {
		t.Fatalf("BuildAuthPayloadV3 mismatch:\n got: %q\nwant: %q", got, want)
	}
}

// Сценарий 2: NormalizeScopes — write⇒+read, admin⇒все три, сортировка, дедуп.
func TestNormalizeScopes(t *testing.T) {
	tests := []struct {
		name  string
		in    []string
		want  []string
	}{
		{
			name: "write adds read",
			in:   []string{"operator.write"},
			want: []string{"operator.read", "operator.write"},
		},
		{
			name: "admin adds read and write",
			in:   []string{"operator.admin"},
			want: []string{"operator.admin", "operator.read", "operator.write"},
		},
		{
			name: "duplicates removed and sorted",
			in:   []string{"operator.write", "operator.read", "operator.write"},
			want: []string{"operator.read", "operator.write"},
		},
		{
			name: "trim and lowercase",
			in:   []string{" Operator.Write ", "operator.read"},
			want: []string{"operator.read", "operator.write"},
		},
		{
			name: "empty scopes stay empty",
			in:   nil,
			want: []string{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NormalizeScopes(tt.in)
			if len(got) != len(tt.want) {
				t.Fatalf("NormalizeScopes(%q) = %q, want %q", tt.in, got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("NormalizeScopes(%q) = %q, want %q", tt.in, got, tt.want)
				}
			}
		})
	}
}

// Сценарий 3: SignPayload round-trip через ed25519.Verify; битая подпись — false.
func TestSignPayloadRoundTrip(t *testing.T) {
	id, err := GenerateIdentity()
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	pubRaw, err := base64.RawURLEncoding.DecodeString(id.PublicB64)
	if err != nil {
		t.Fatalf("decode public key: %v", err)
	}
	if len(pubRaw) != ed25519.PublicKeySize {
		t.Fatalf("public key size = %d, want %d", len(pubRaw), ed25519.PublicKeySize)
	}
	if got, want := id.DeviceID, DeviceIDHexFromRaw(pubRaw); got != want {
		t.Fatalf("DeviceID = %q, want %q", got, want)
	}

	payload := "v3|device|gateway-client|backend|operator|operator.read,operator.write|1734199200123||nonce|windows|windows"
	sigB64 := id.SignPayload(payload)
	sigRaw, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		t.Fatalf("signature is not raw base64url: %v", err)
	}
	if len(sigRaw) != ed25519.SignatureSize {
		t.Fatalf("signature size = %d, want %d", len(sigRaw), ed25519.SignatureSize)
	}
	if !ed25519.Verify(pubRaw, []byte(payload), sigRaw) {
		t.Fatal("ed25519.Verify failed for freshly signed payload")
	}

	bad := append([]byte(nil), sigRaw...)
	bad[0] ^= 0xFF
	if ed25519.Verify(pubRaw, []byte(payload), bad) {
		t.Fatal("ed25519.Verify accepted a corrupted signature")
	}
}

// Сценарий 4: DeviceIDHexFromRaw — предвычисленный вектор sha256(0x01..0x20).
func TestDeviceIDHexFromRawVector(t *testing.T) {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = byte(i + 1)
	}
	const want = "ae216c2ef5247a3782c135efa279a3e4cdc61094270f5d2be58c6204b7a612c9"
	if got := DeviceIDHexFromRaw(raw); got != want {
		t.Fatalf("DeviceIDHexFromRaw = %q, want %q", got, want)
	}
}

// Сценарий 5: LoadOrCreateIdentity — создание файла, перечитывание, та же пара.
func TestLoadOrCreateIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")

	id1, err := LoadOrCreateIdentity(path)
	if err != nil {
		t.Fatalf("LoadOrCreateIdentity (create): %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("identity file not created: %v", err)
	}

	id2, err := LoadOrCreateIdentity(path)
	if err != nil {
		t.Fatalf("LoadOrCreateIdentity (reload): %v", err)
	}
	if id1.DeviceID != id2.DeviceID || id1.PublicB64 != id2.PublicB64 {
		t.Fatal("reloaded identity does not match the created one")
	}

	// Перечитанная пара должна подписывать валидно.
	payload := "v3|reload|check"
	sigRaw, err := base64.RawURLEncoding.DecodeString(id2.SignPayload(payload))
	if err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	pubRaw, err := base64.RawURLEncoding.DecodeString(id2.PublicB64)
	if err != nil {
		t.Fatalf("decode public key: %v", err)
	}
	if !ed25519.Verify(pubRaw, []byte(payload), sigRaw) {
		t.Fatal("reloaded identity signature does not verify")
	}
}