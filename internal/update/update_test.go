package update

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// signManifest builds a manifest whose Signature is an ed25519 signature over
// the binary bytes, and SHA256 the hex sha256 of the binary.
func signManifest(t *testing.T, priv ed25519.PrivateKey, binary []byte, version, url string) Manifest {
	t.Helper()
	sum := sha256.Sum256(binary)
	sig := ed25519.Sign(priv, binary)
	return Manifest{
		Version:   version,
		URL:       url,
		SHA256:    hex.EncodeToString(sum[:]),
		Signature: base64.StdEncoding.EncodeToString(sig),
	}
}

func TestParseManifestValid(t *testing.T) {
	data := `{"version":"1.2.3","url":"https://example.com/hearthd.exe","sha256":"aa","signature":"bb"}`
	m, err := ParseManifest([]byte(data))
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if m.Version != "1.2.3" || m.URL != "https://example.com/hearthd.exe" || m.SHA256 != "aa" || m.Signature != "bb" {
		t.Fatalf("manifest = %+v", m)
	}
}

func TestParseManifestMissingFields(t *testing.T) {
	// signature empty → error.
	if _, err := ParseManifest([]byte(`{"version":"1.0.0","url":"u","sha256":"aa"}`)); err == nil {
		t.Fatal("expected error for missing signature")
	}
	// version empty → error.
	if _, err := ParseManifest([]byte(`{"url":"u","sha256":"aa","signature":"bb"}`)); err == nil {
		t.Fatal("expected error for missing version")
	}
}

func TestParseManifestInvalidJSON(t *testing.T) {
	if _, err := ParseManifest([]byte(`not json`)); err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestVerifyBinaryValid(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	binary := []byte("new hearthd binary contents")
	m := signManifest(t, priv, binary, "1.2.3", "https://example.com/hearthd.exe")
	pubHex := hex.EncodeToString(pub)
	if err := VerifyBinary(binary, m, pubHex); err != nil {
		t.Fatalf("VerifyBinary: %v", err)
	}
}

func TestVerifyBinarySha256Mismatch(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	binary := []byte("binary")
	m := signManifest(t, priv, binary, "1.0.0", "u")
	// Tamper: flip a byte without updating sha256/signature.
	tampered := []byte("BINARy")
	if err := VerifyBinary(tampered, m, hex.EncodeToString(pub)); err == nil {
		t.Fatal("expected sha256 mismatch error")
	} else if !strings.Contains(err.Error(), "sha256") {
		t.Fatalf("expected sha256 error, got %v", err)
	}
}

func TestVerifyBinaryBadSignature(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	binary := []byte("binary")
	m := signManifest(t, priv, binary, "1.0.0", "u")
	// Correct sha256 but wrong signature (signed by a different key).
	_, otherPriv, _ := ed25519.GenerateKey(nil)
	m.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(otherPriv, binary))
	if err := VerifyBinary(binary, m, hex.EncodeToString(pub)); err == nil {
		t.Fatal("expected signature verification error")
	}
}

func TestVerifyBinaryNoKey(t *testing.T) {
	m := Manifest{Version: "1.0.0", SHA256: "aa", Signature: "bb"}
	err := VerifyBinary([]byte("x"), m, "")
	if !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled, got %v", err)
	}
}

func TestVerifyBinaryInvalidPublicKey(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(nil)
	binary := []byte("binary")
	m := signManifest(t, priv, binary, "1.0.0", "u")
	// garbage public key (wrong length / not hex)
	if err := VerifyBinary(binary, m, "zzzz"); err == nil {
		t.Fatal("expected invalid public key error")
	}
}

func TestCompareVersions(t *testing.T) {
	cases := []struct {
		a, b string
		want int // sign of expected result
	}{
		{"1.2.3", "1.2.4", -1},
		{"1.2.4", "1.2.3", 1},
		{"1.10.0", "1.9.0", 1}, // numeric, not lexical
		{"1.0.0", "1.0.0", 0},
		{"v1.0.0", "1.0.0", 0}, // v prefix ignored
		{"1.2", "1.2.0", 0},    // missing parts treated as 0
		{"2.0.0", "10.0.0", -1},
	}
	for _, c := range cases {
		got := CompareVersions(c.a, c.b)
		var sign int
		switch {
		case got > 0:
			sign = 1
		case got < 0:
			sign = -1
		}
		if sign != c.want {
			t.Errorf("CompareVersions(%q,%q) = %d, want sign %d", c.a, c.b, got, c.want)
		}
	}
}

func TestApplyUpdateSuccess(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(nil)
	newBinary := []byte("NEW binary v2")
	m := signManifest(t, priv, newBinary, "2.0.0", "u")

	dir := t.TempDir()
	exePath := filepath.Join(dir, "hearthd.exe")
	oldBinary := []byte("OLD binary v1")
	if err := os.WriteFile(exePath, oldBinary, 0o755); err != nil {
		t.Fatal(err)
	}

	if err := ApplyUpdate(newBinary, m, hex.EncodeToString(pub), exePath); err != nil {
		t.Fatalf("ApplyUpdate: %v", err)
	}
	got, _ := os.ReadFile(exePath)
	if string(got) != string(newBinary) {
		t.Errorf("exe = %q, want %q", got, newBinary)
	}
	backup, err := os.ReadFile(exePath + ".old")
	if err != nil {
		t.Fatalf("backup missing: %v", err)
	}
	if string(backup) != string(oldBinary) {
		t.Errorf("backup = %q, want %q", backup, oldBinary)
	}
}

func TestApplyUpdateVerifyFailureLeavesBinaryUntouched(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(nil)
	goodBinary := []byte("good")
	m := signManifest(t, priv, goodBinary, "2.0.0", "u")

	dir := t.TempDir()
	exePath := filepath.Join(dir, "hearthd.exe")
	oldBinary := []byte("ORIGINAL")
	os.WriteFile(exePath, oldBinary, 0o755)

	// Provide a binary that does NOT match the manifest (bad sha256).
	bad := []byte("tampered")
	err := ApplyUpdate(bad, m, "0000000000000000000000000000000000000000000000000000000000000000", exePath)
	if err == nil {
		t.Fatal("expected verification error")
	}
	got, _ := os.ReadFile(exePath)
	if string(got) != string(oldBinary) {
		t.Errorf("exe changed on failure: %q", got)
	}
	if _, err := os.ReadFile(exePath + ".old"); err == nil {
		t.Error("backup should not exist after verify failure")
	}
}

// ensure json import is used (ParseManifest tests rely on it indirectly).
var _ = json.Marshal
