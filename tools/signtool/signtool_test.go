package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/NordSteph/hearth/internal/update"
)

func TestBuildManifestUnsigned(t *testing.T) {
	bin := []byte("fake-binary-bytes")
	m, err := buildManifest(bin, "1.2.3", "https://example.com/hearthd.exe", "")
	if err != nil {
		t.Fatalf("buildManifest: %v", err)
	}
	if m.Version != "1.2.3" || m.URL != "https://example.com/hearthd.exe" {
		t.Errorf("manifest fields: %+v", m)
	}
	sum := sha256.Sum256(bin)
	if m.SHA256 != hex.EncodeToString(sum[:]) {
		t.Errorf("sha256 mismatch: %s", m.SHA256)
	}
	if m.Signature != "" {
		t.Error("unsigned manifest must have empty signature")
	}
}

func TestBuildManifestSignedRoundTrip(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	seed := []byte(priv)[:32]
	privHex := hex.EncodeToString(seed)
	bin := []byte("fake-binary-bytes")

	m, err := buildManifest(bin, "1.0.0", "https://example.com/x", privHex)
	if err != nil {
		t.Fatalf("buildManifest signed: %v", err)
	}
	if m.Signature == "" {
		t.Fatal("signature must not be empty")
	}
	// Round trip through the daemon's verification logic (internal/update).
	pubHex := hex.EncodeToString(pub)
	if err := update.VerifyBinary(bin, m, pubHex); err != nil {
		t.Fatalf("VerifyBinary on signed manifest: %v", err)
	}
}

func TestBuildManifestBadKey(t *testing.T) {
	if _, err := buildManifest([]byte("x"), "1.0.0", "u", "nothex"); err == nil {
		t.Error("non-hex key must fail")
	}
	if _, err := buildManifest([]byte("x"), "1.0.0", "u", "001102"); err == nil {
		t.Error("wrong-length seed must fail")
	}
}

func TestBuildManifestRequiresVersionAndURL(t *testing.T) {
	if _, err := buildManifest([]byte("x"), "", "u", ""); err == nil {
		t.Error("empty version must fail")
	}
	if _, err := buildManifest([]byte("x"), "1.0.0", "", ""); err == nil {
		t.Error("empty url must fail")
	}
}

func TestDerivePublicKey(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	privHex := hex.EncodeToString([]byte(priv)[:32])
	pubHex, err := derivePublicKey(privHex)
	if err != nil {
		t.Fatalf("derivePublicKey: %v", err)
	}
	if pubHex != hex.EncodeToString(priv.Public().(ed25519.PublicKey)) {
		t.Errorf("derived public key mismatch: %s", pubHex)
	}
	if _, err := derivePublicKey("zz"); err == nil {
		t.Error("bad hex must fail")
	}
}

func TestWriteManifestFileJSONShape(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "manifest.json")
	m := update.Manifest{Version: "2.0.0", URL: "https://example.com/b", SHA256: "ab", Signature: "cd"}
	if err := writeManifestFile(path, m); err != nil {
		t.Fatalf("writeManifestFile: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// The file must be parsed by the daemon's manifest parser.
	parsed, err := update.ParseManifest(data)
	if err != nil {
		t.Fatalf("ParseManifest on written file: %v", err)
	}
	if parsed != m {
		t.Errorf("round trip mismatch: %+v vs %+v", parsed, m)
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"version"`) || !strings.Contains(string(data), `"signature"`) {
		t.Error("manifest.json must use version/url/sha256/signature keys")
	}
}
